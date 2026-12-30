#!/usr/bin/env python3
"""Ежедневный сторож застрявших приёмок (#1746, решение владельца 17.10.2026).

Ищет три случая и шлёт ОДНО сообщение в Telegram (только если что-то найдено):
1. открытая приёмка в журнале дежурного без движения дольше порога
   (движение — наблюдение pass/fail, регистрация, правка/подтверждение определения,
   закрытие; перенос срока `monitor` и наблюдение unknown движением не считаются);
2. код слит (PR с `Refs/Closes/Fixes #N`) дольше порога, а issue открыта и открытой
   приёмки в журнале у неё нет (застрявшая приёмка уже попала в п.1);
3. статус карточки на доске не совпадает с фактом (issue закрыта, а не Done;
   слито и открыто, а Todo/Backlog/без статуса).

Только чтение: журнал открывается в режиме ro, GitHub — через `gh` (GET/GraphQL query).
`--dry-run` печатает сообщение вместо отправки.
"""
import argparse
import datetime as dt
import json
import re
import socket
import sqlite3
import subprocess
import sys
import urllib.parse
import urllib.request

JOURNAL = "/root/data-platform-football/.local/acceptance/state/acceptance.sqlite3"
TG_ENV = "/root/.claude/telegram.env"
REPO = "sergeykuznetsov1995/data-platform-football"
PROJECT_OWNER, PROJECT_NUMBER = "sergeykuznetsov1995", 2
THRESHOLD_DAYS = 3
MERGED_LOOKBACK_DAYS = 30
MAX_CHARS = 3800  # предел Telegram 4096 с запасом на заголовок
PROGRESS_KINDS = ("registered", "definition_confirmed", "definition_revised", "closed")
REF_RE = re.compile(r"\b(?:refs|closes|fixes)\s+#(\d+)", re.I)


def parse_ts(value):
    return dt.datetime.fromisoformat(value.replace("Z", "+00:00"))


def gh_json(args):
    out = subprocess.run(["gh", *args], check=True, capture_output=True, text=True).stdout
    return json.loads(out)


def journal_records(now):
    """Открытые записи: id -> {issue, idle_days, reason}."""
    con = sqlite3.connect(f"file:{JOURNAL}?mode=ro", uri=True)
    last = {}
    for acc_id, kind, payload, at in con.execute(
            "SELECT acceptance_id, kind, payload, at FROM events"):
        if kind == "observation":
            if str(json.loads(payload).get("status")).lower() not in ("pass", "fail"):
                continue
        elif kind not in PROGRESS_KINDS:
            continue
        ts = parse_ts(at)
        if acc_id not in last or ts > last[acc_id]:
            last[acc_id] = ts
    records = {}
    for acc_id, data in con.execute("SELECT id, data FROM records"):
        data = json.loads(data)
        if data.get("closed"):
            continue
        moved = last.get(acc_id)
        records[acc_id] = {
            "issue": (data.get("definition") or {}).get("issue"),
            "idle_days": (now - moved).days if moved else None,
            "reason": " ".join(str(data.get("reason") or "").split())[:70],
        }
    return records


def merged_refs(now):
    """issue -> самый ранний merge PR, который на неё ссылается (за lookback)."""
    since = (now - dt.timedelta(days=MERGED_LOOKBACK_DAYS)).date().isoformat()
    prs = gh_json(["pr", "list", "-R", REPO, "--state", "merged", "-L", "500",
                   "--search", f"merged:>={since}",
                   "--json", "number,title,body,mergedAt,closingIssuesReferences"])
    refs = {}
    for pr in prs:
        nums = {int(n) for n in REF_RE.findall(f"{pr['title']}\n{pr['body'] or ''}")}
        nums |= {i["number"] for i in pr.get("closingIssuesReferences") or []}
        merged = parse_ts(pr["mergedAt"])
        for n in nums:
            if n not in refs or merged < refs[n][0]:
                refs[n] = (merged, pr["number"])
    return refs


def board_items():
    """issue -> (state, status) по всем карточкам доски."""
    query = """query($o:String!,$n:Int!,$c:String){user(login:$o){projectV2(number:$n){
      items(first:100,after:$c){pageInfo{hasNextPage endCursor} nodes{
        status:fieldValueByName(name:"Status"){... on ProjectV2ItemFieldSingleSelectValue{name}}
        content{... on Issue{number state repository{nameWithOwner}}}}}}}}"""
    items, cursor = {}, None
    while True:
        args = ["api", "graphql", "-f", f"query={query}", "-f", f"o={PROJECT_OWNER}",
                "-F", f"n={PROJECT_NUMBER}"]
        if cursor:
            args += ["-f", f"c={cursor}"]
        page = gh_json(args)["data"]["user"]["projectV2"]["items"]
        for node in page["nodes"]:
            content = node.get("content") or {}
            if content.get("repository", {}).get("nameWithOwner") == REPO:
                items[content["number"]] = (content["state"],
                                            (node.get("status") or {}).get("name"))
        if not page["pageInfo"]["hasNextPage"]:
            return items
        cursor = page["pageInfo"]["endCursor"]


def issue_state(number, board):
    if number in board:
        return board[number][0]
    return gh_json(["issue", "view", str(number), "-R", REPO, "--json", "state"])["state"]


def find_problems(now):
    records = journal_records(now)
    refs = merged_refs(now)
    board = board_items()
    record_issues = {r["issue"] for r in records.values() if r["issue"]}
    stale, merged_open, mismatch = [], [], []

    for acc_id, r in sorted(records.items()):
        if r["issue"] is None:
            stale.append(f"• {acc_id}: нет номера issue")
        elif r["idle_days"] is None or r["idle_days"] >= THRESHOLD_DAYS:
            idle = "проверок не было" if r["idle_days"] is None else f"{r['idle_days']} дн."
            stale.append(f"• #{r['issue']} ({acc_id}), {idle}: {r['reason'] or '—'}")

    for number, (merged, pr) in sorted(refs.items()):
        days = (now - merged).days
        if days < THRESHOLD_DAYS or issue_state(number, board) != "OPEN":
            continue
        if number not in record_issues:
            merged_open.append(f"• #{number}: PR #{pr} слит {days} дн. назад")
        status = board.get(number, (None, None))[1]
        if status in (None, "Todo", "Backlog"):
            mismatch.append(f"• #{number}: код слит, на доске «{status or 'нет статуса'}»")

    for number, (state, status) in sorted(board.items()):
        if state == "CLOSED" and status != "Done":
            mismatch.append(f"• #{number}: закрыта, на доске «{status or 'нет статуса'}»")
    return stale, merged_open, mismatch


def render(sections, full):
    lines = []
    for title, items in sections:
        if items:
            lines.append(f"{title} ({len(items)}):")
            lines.extend(items)
    text = "\n".join(lines)
    if not full and len(text) > MAX_CHARS:
        cut = text[:MAX_CHARS].rsplit("\n", 1)[0]
        rest = text.count("\n") - cut.count("\n")
        text = f"{cut}\n… и ещё {rest} строк — полный список: запуск с --dry-run."
    return text


def tg_send_checked(text):
    """Копия morning_report.tg_send_checked: None — доставлено, иначе причина (без токена)."""
    try:
        env = {}
        with open(TG_ENV) as fh:
            for env_line in fh:
                if "=" in env_line:
                    key, value = env_line.strip().split("=", 1)
                    env[key] = value.strip("'\"")
        data = urllib.parse.urlencode({
            "chat_id": env["TELEGRAM_CHAT_ID"],
            "text": f"[{socket.gethostname()}] {text}",
        }).encode()
        url = f"https://api.telegram.org/bot{env['TELEGRAM_BOT_TOKEN']}/sendMessage"
        with urllib.request.urlopen(url, data, timeout=15) as resp:
            body = json.loads(resp.read())
    except Exception as exc:  # noqa: BLE001 — причина уходит в лог, не в исключение
        return f"{type(exc).__name__}: {str(exc)[:200]}"
    return None if body.get("ok") else str(body.get("description"))[:200]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true", help="печатать, не отправлять")
    args = parser.parse_args()
    now = dt.datetime.now(dt.timezone.utc)
    stale, merged_open, mismatch = find_problems(now)
    body = render([
        (f"Приёмки без движения ≥{THRESHOLD_DAYS} дн. — проверить и закрыть / записать, "
         f"что мешает / снять приёмку", stale),
        (f"Код слит ≥{THRESHOLD_DAYS} дн., issue открыта — закрыть / завести приёмку / "
         f"вернуть в работу", merged_open),
        ("Доска не совпадает с фактом — поправить статус", mismatch),
    ], full=args.dry_run)
    stamp = now.astimezone(dt.timezone(dt.timedelta(hours=3))).strftime("%d.%m %H:%M МСК")
    if not body:
        print(f"{stamp}: застрявших нет")
        return 0
    text = f"Застрявшие задачи, {stamp}\n{body}"
    if args.dry_run:
        print(text)
        return 0
    error = tg_send_checked(text)
    print(f"{stamp}: найдено {len(stale)}/{len(merged_open)}/{len(mismatch)}, "
          f"отправка: {error or 'ok'}")
    return 1 if error else 0


if __name__ == "__main__":
    sys.exit(main())
