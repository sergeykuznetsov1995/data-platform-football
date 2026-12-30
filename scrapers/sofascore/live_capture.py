"""One-lease, one-browser SofaScore production JSON transport.

The capture engine owns endpoint resume, rate limiting, retries, raw persistence
and the local verified-canary ledger.  This adapter owns only the paid data
plane: one authenticated proxy lease and one warmed Camoufox page for the whole
logical task.  Provider bytes are read from the proxy control plane immediately
before and after every exact JSON request and returned to the engine as the
authoritative ``HttpPayload.provider_bytes`` value.
"""

from __future__ import annotations

import hashlib
import ipaddress
import logging
import os
import time
from contextlib import AbstractContextManager, ExitStack
from types import SimpleNamespace
from typing import Any, Callable, Mapping, Optional, Sequence
from urllib.parse import urlsplit

from scrapers.sofascore.capture_engine import (
    HttpPayload,
    ProviderBudgetToken,
    SofaScoreCaptureEngine,
    TransportError,
)
from scripts.proxy_filter.budget import (
    BudgetAccountingError,
    ProxyBudgetExceeded,
)
from scrapers.sofascore.camoufox_capture import AnchorChallengeError, ProxyConnectivityError
from scrapers.sofascore.lease_client import (
    SofascoreLeaseControlUnavailable,
    SofascoreLeaseError,
    SofascoreLeaseRejected,
)
from scrapers.sofascore.manifest import ManifestStatus
from scrapers.sofascore.workload_plan import SignedDagRunPlan, WorkloadAllocation


log = logging.getLogger(__name__)

_ALLOWED_SOURCE_HOSTS = frozenset({"api.sofascore.com", "www.sofascore.com"})

# Gateway rejection codes that mean "this lease/slot is gone or still held",
# not "the budget is spent": a latched lease refuses its next endpoint
# boundary (409 endpoint_concurrent) and a clean close (409
# lease_close_pending), and until the reaper reclaims it
# (LATCHED_SLOT_RECLAIM_GRACE_SECONDS = 30) a fresh lease for the same
# allocation is refused (409 concurrent_allocation / 429 concurrency_limited).
# Any other control-plane error (a protocol error included) is not a loss.
_LEASE_LOST_CODES = frozenset(
    {
        "endpoint_concurrent",
        "concurrent_allocation",
        "concurrency_limited",
        "lease_close_pending",
    }
)
_RELEASE_WAIT_SECONDS = 35
_REACQUIRE_ATTEMPTS = 3
_REACQUIRE_STEP_SECONDS = 10
_relaunch_sleep = time.sleep

# Smallest lease worth entering a paid capture with: a single warmed HTTPS
# fetch costs at least a few KiB of provider traffic (TLS + headers + body),
# so a lease clamped below this can only die mid-request (#1044: attempts
# were granted 29-byte leases from an exhausted allocation's remainder).
_VIABLE_LEASE_FLOOR_BYTES = 4096


def _record_body_size(record: Any) -> int:
    """Byte size of a fetched record's body (a lower bound of its traffic)."""
    body = record.get("body") if isinstance(record, dict) else None
    if isinstance(body, str):
        return len(body.encode("utf-8"))
    if isinstance(body, bytes):
        return len(body)
    return 0


def _zero_traffic() -> dict[str, Any]:
    return {
        "paid_proxy_bytes": 0,
        "paid_proxy_mb": 0.0,
        "browser_sessions": 0,
        "browser_navigations": 0,
        "navigations": 0,
        "request_count": 0,
        "endpoint_request_count": 0,
        "source_request_count": 0,
        "http_429": 0,
        "control_channel_failures": 0,
        "accounting_uncertain": 0,
        "cache_hit_rate": 1.0,
        "replay_hit_rate": 1.0,
        "endpoint_completeness": 1.0,
        "provider_total_bytes": 0,
        "endpoint_provider_bytes": {},
        "endpoint_request_provider_bytes": {},
        "proxy_exit_hash": None,
        "lease_relaunches": 0,
    }


def _positive_int(value: object, label: str) -> int:
    if isinstance(value, bool):
        raise ValueError(f"{label} must be a positive integer")
    try:
        parsed = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{label} must be a positive integer") from exc
    if parsed <= 0:
        raise ValueError(f"{label} must be a positive integer")
    return parsed


def _boolean(value: object, label: str) -> bool:
    token = str(value).strip().lower()
    if token in {"1", "true", "yes"}:
        return True
    if token in {"0", "false", "no", ""}:
        return False
    raise ValueError(f"{label} must be a boolean")


def hash_proxy_exit(value: object) -> str:
    """Validate and irreversibly anonymize a canary's residential exit."""

    try:
        normalized = str(ipaddress.ip_address(value))
    except (TypeError, ValueError):
        raise ValueError("SofaScore canary exit probe returned no valid IP") from None
    return hashlib.sha256(normalized.encode("ascii")).hexdigest()


class LeaseBackedCamoufoxTransport(AbstractContextManager):
    """A synchronous single-page transport for sequential EndpointSpecs.

    Construction and ``__enter__`` do not start a browser.  The first engine-
    authorised ``request`` starts and warms Camoufox, so every provider byte is
    inside an endpoint reservation.  Subsequent requests reuse that page.  A
    challenge may re-navigate the same browser, but the adapter never opens a
    second cold session for the logical task.
    """

    # The page-level route observes navigation and every SofaScore data XHR.
    # The engine still reserves/finishes provider bytes per EndpointSpec, but
    # deliberately skips its logical limiter for this transport.
    paces_requests = True

    def __init__(
        self,
        engine: SofaScoreCaptureEngine,
        *,
        canonical_url: str,
        scope: str,
        entity: str,
        control_url: Optional[str] = None,
        lease_ttl_seconds: Optional[int] = None,
        mode: Optional[str] = None,
        exit_probe_enabled: Optional[bool] = None,
        workload_plan: Optional[SignedDagRunPlan | Mapping[str, Any]] = None,
        allocation_id: str = "",
        attempt_id: Optional[str] = None,
        lease_client_factory: Optional[Callable[..., Any]] = None,
        capture_factory: Optional[Callable[..., Any]] = None,
    ) -> None:
        if engine.budget is None:
            raise ValueError("live SofaScore transport requires a verified budget")
        parsed = urlsplit(str(canonical_url))
        if parsed.scheme != "https" or parsed.hostname not in _ALLOWED_SOURCE_HOSTS:
            raise ValueError("canonical_url must be an official HTTPS SofaScore URL")
        self.engine = engine
        self.canonical_url = str(canonical_url)
        self.scope = str(scope)
        self.entity = str(entity)
        self.mode = str(
            mode or os.environ.get("SOFASCORE_PROXY_LEASE_MODE", "production")
        ).strip().lower()
        if self.mode not in {"production", "canary"}:
            raise ValueError("SofaScore proxy lease mode must be production or canary")
        if not _boolean(
            os.environ.get("SOFASCORE_BLOCK_RESOURCES", "1"),
            "SOFASCORE_BLOCK_RESOURCES",
        ):
            raise ValueError(
                "paid SofaScore transport requires resource blocking enabled"
            )
        self.exit_probe_enabled = (
            _boolean(
                os.environ.get("SOFASCORE_CANARY_EXIT_PROBE", "0"),
                "SOFASCORE_CANARY_EXIT_PROBE",
            )
            if exit_probe_enabled is None
            else bool(exit_probe_enabled)
        )
        if self.exit_probe_enabled and self.mode != "canary":
            raise ValueError("proxy exit probe is restricted to SofaScore canary leases")
        self.workload_plan: Optional[SignedDagRunPlan]
        self.allocation: Optional[WorkloadAllocation]
        if self.mode == "production":
            if isinstance(workload_plan, SignedDagRunPlan):
                self.workload_plan = workload_plan
            elif isinstance(workload_plan, Mapping):
                self.workload_plan = SignedDagRunPlan.from_dict(workload_plan)
            else:
                raise ValueError(
                    "production SofaScore transport requires a signed workload plan"
                )
            if self.workload_plan.run_id.count("::") != 1:
                raise ValueError(
                    "production workload run_id must end in "
                    "::season, ::season_fields, ::targets or ::players"
                )
            self.base_run_id, self.workload_phase = (
                self.workload_plan.run_id.rsplit("::", 1)
            )
            if (
                not self.base_run_id
                or self.workload_phase not in {"season", "season_fields", "targets", "players"}
            ):
                raise ValueError(
                    "production workload run_id must end in "
                    "::season, ::season_fields, ::targets or ::players"
                )
            try:
                self.allocation = next(
                    item
                    for item in self.workload_plan.allocations
                    if item.allocation_id == str(allocation_id).strip()
                )
            except StopIteration as exc:
                raise ValueError(
                    "allocation_id is absent from the signed workload plan"
                ) from exc
            self.attempt_id = str(
                attempt_id
                if attempt_id is not None
                else os.environ.get("AIRFLOW_CTX_TRY_NUMBER", "")
            ).strip()
            if not self.attempt_id:
                raise ValueError("production SofaScore transport requires attempt_id")
            if (
                self.engine.run_id != self.workload_plan.run_id
                or self.engine.task_id != self.allocation.task_id
            ):
                raise ValueError(
                    "capture engine run/task do not match signed workload allocation"
                )
        else:
            if workload_plan is not None or allocation_id or attempt_id is not None:
                raise ValueError("canary transport cannot carry production allocations")
            self.workload_plan = None
            self.allocation = None
            self.attempt_id = ""
            self.base_run_id = ""
            self.workload_phase = ""
        self.control_url = (
            control_url
            or os.environ.get("SOFASCORE_PROXY_CONTROL_URL", "")
        ).strip()
        if not self.control_url:
            raise ValueError("SOFASCORE_PROXY_CONTROL_URL is required for live capture")
        self.lease_ttl_seconds = _positive_int(
            lease_ttl_seconds
            if lease_ttl_seconds is not None
            else os.environ.get("SOFASCORE_PROXY_LEASE_TTL_SECONDS", "3600"),
            "SofaScore proxy lease TTL",
        )
        self._lease_client_factory = lease_client_factory
        self._capture_factory = capture_factory
        self._client = None
        self._lease = None
        self._capture_cm = None
        self._capture = None
        self._entered = False
        self._closed = False
        self._anchor_attempts = 0
        self._broken = False
        self._needs_rewarm = False
        self._accounted_provider_bytes = 0
        self._last_stats = None
        self._proxy_exit_hash: Optional[str] = None
        self._browser_started = False
        self._browser_reported = False
        self._last_teardown_browser_sessions = 0
        self._last_teardown_navigations = 0
        self._upstream_fingerprint: Optional[str] = None
        self._observed_upstream_repins = 0
        self._endpoint_request_provider_bytes: dict[str, list[int]] = {}
        self._retains_tail_owner = False
        self._tail_accounting_failed = False
        self._tail_endpoint: Optional[str] = None
        self._prepared_boundary: Optional[tuple[str, str, str]] = None
        self._completed = False
        # Set (to the redacted reason) when the gateway revoked this lease
        # mid-batch; ``capture_live_specs`` may then re-lease once (#1218).
        self.lease_lost: Optional[str] = None

    @property
    def hard_run_bytes(self) -> int:
        local_budget = _positive_int(
            self.engine.budget.policy.hard_run_bytes,
            "local SofaScore hard run budget",
        )
        if self.mode == "canary":
            experimental_cap = _positive_int(
                os.environ.get(
                    "PROXY_FILTER_SOFASCORE_CANARY_HARD_CAP_BYTES", "0"
                ),
                "SofaScore canary hard cap",
            )
            if experimental_cap != local_budget:
                raise BudgetAccountingError(
                    "local canary budget differs from proxy-filter hard cap"
                )
        elif self.workload_plan is not None and self.allocation is not None:
            local_artifact = str(
                getattr(
                    self.engine.budget.policy,
                    "parent_artifact_id",
                    getattr(self.engine.budget.policy, "artifact_id", ""),
                )
            )
            local_class = getattr(
                self.engine.budget.policy, "workload_class", None
            )
            if (
                local_artifact != self.workload_plan.artifact_id
                or local_budget != self.allocation.budget_bytes
                or (
                    local_class is not None
                    and str(local_class) != self.allocation.workload_class
                )
            ):
                raise BudgetAccountingError(
                    "local allocation budget differs from the signed workload plan"
                )
        return local_budget

    @property
    def signed_run_cap_bytes(self) -> int:
        if self.workload_plan is not None:
            return self.workload_plan.run_cap_bytes
        return self.hard_run_bytes

    def __enter__(self) -> "LeaseBackedCamoufoxTransport":
        if self._entered:
            raise RuntimeError("SofaScore live transport cannot be entered twice")
        if self._lease_client_factory is None:
            from scrapers.sofascore.lease_client import SofascoreLeaseClient

            client_factory = SofascoreLeaseClient
        else:
            client_factory = self._lease_client_factory
        self._client = client_factory(self.control_url)
        expected_dag_ids = (
            frozenset({"dag_canary_sofascore_proxy"})
            if self.mode == "canary"
            else frozenset({
                "dag_ingest_sofascore",
                "dag_backfill_sofascore_all_mens",
                "dag_refresh_sofascore_all_mens",
                "dag_players_sofascore_all_mens",
            })
        )
        default_dag_id = (
            "dag_canary_sofascore_proxy"
            if self.mode == "canary"
            else "dag_ingest_sofascore"
        )
        dag_id = os.environ.get("AIRFLOW_CTX_DAG_ID", default_dag_id)
        if dag_id not in expected_dag_ids:
            raise ValueError(
                f"SofaScore {self.mode} transport requires dag_id in "
                f"{sorted(expected_dag_ids)}"
            )
        try:
            self._lease = self._client.acquire(
                max_bytes=self.hard_run_bytes,
                ttl_seconds=self.lease_ttl_seconds,
                dag_id=dag_id,
                run_id=(
                    self.workload_plan.run_id
                    if self.workload_plan is not None
                    else self.engine.run_id
                ),
                task_id=(
                    self.allocation.task_id
                    if self.allocation is not None
                    else self.engine.task_id
                ),
                scope=self.scope,
                entity=self.entity,
                canonical_url=self.canonical_url,
                source=(
                    "sofascore_canary" if self.mode == "canary" else "sofascore"
                ),
                workload_plan=self.workload_plan,
                allocation_id=(self.allocation.allocation_id if self.allocation else ""),
                attempt_id=self.attempt_id,
            )
            self._last_stats = self._validate_stats(
                self._client.stats(self._lease)
            )
            if int(self._last_stats.total_bytes) != 0:
                raise BudgetAccountingError(
                    "new SofaScore lease already has provider traffic"
                )
            # The gateway clamps the lease to the allocation's REMAINDER, so a
            # near-exhausted allocation yields a technically valid lease of a
            # few bytes. The first paid fetch then dies mid-CONNECT and
            # surfaces as "residential exit unreachable (InvalidProxy)" —
            # the misdiagnosis that hid #1044 for two shifts. This transport
            # only exists to perform paid fetches, so a lease below the
            # smallest viable fetch is budget exhaustion; name it as such.
            granted = int(getattr(self._lease, "max_bytes", 0) or 0)
            requested = int(self.hard_run_bytes)
            if granted < min(requested, _VIABLE_LEASE_FLOOR_BYTES):
                raise ProxyBudgetExceeded(
                    "SofaScore allocation budget is exhausted: gateway "
                    f"clamped the lease to {granted} of the requested "
                    f"{requested} bytes — below the smallest viable paid "
                    "fetch. Prior attempts consumed the allocation (#1044); "
                    "this is not a residential exit failure."
                )
        except BaseException:
            if self._lease is not None:
                try:
                    self._client.close(self._lease)
                except Exception:
                    pass
            self._closed = True
            raise
        self._entered = True
        return self

    def _new_capture(self):
        # Keep the bearer token out of URLs, exception text and browser logs.
        # The control client validates the unauthenticated proxy URL returned by
        # the filter and exposes Playwright's split credential representation.
        proxy = self._client.playwright_proxy(self._lease)
        if self._capture_factory is not None:
            return self._capture_factory(
                proxy=proxy,
                request_limiter=self.engine.rate_limiter.acquire,
            )
        from scrapers.sofascore.safari_capture import (
            SofascoreAdaptiveCapture,
            capture_transport_mode,
            safari_rate_limiter,
        )

        if (
            not self.exit_probe_enabled
            and capture_transport_mode(os.environ) == "safari_with_fallback"
        ):
            limiter = getattr(self.engine, "_sofascore_safari_limiter", None)
            if limiter is None:
                limiter = safari_rate_limiter(os.environ)
                self.engine._sofascore_safari_limiter = limiter
            return SofascoreAdaptiveCapture(
                proxy=proxy,
                rate_limiter_obj=limiter,
            )
        from scrapers.sofascore.camoufox_capture import SofascoreCamoufoxCapture

        return SofascoreCamoufoxCapture(
            proxy=proxy,
            request_limiter=self.engine.rate_limiter.acquire,
        )

    def _safe_error(self, exc: BaseException) -> str:
        from scrapers.sofascore.lease_client import redact_sensitive

        token = str(getattr(self._lease, "token", "") or "")
        return redact_sensitive(exc, secrets=(token,))

    def _validate_stats(self, stats: Any) -> Any:
        """Bind every meter observation to this exact lease and policy."""

        if self._lease is None:
            raise BudgetAccountingError("SofaScore stats arrived without a lease")
        expected_source = (
            "sofascore_canary" if self.mode == "canary" else "sofascore"
        )
        expected_artifact = str(
            (
                self.workload_plan.artifact_id
                if self.workload_plan is not None
                else getattr(self.engine.budget.policy, "artifact_id", "")
            )
            or ""
        )
        expected_budget = self.signed_run_cap_bytes
        fingerprint = str(getattr(stats, "upstream_fingerprint", "") or "")
        if (
            getattr(self._lease, "source", None) != expected_source
            or getattr(stats, "source", None) != expected_source
            or str(getattr(stats, "budget_artifact_id", "") or "")
            != expected_artifact
            or int(getattr(stats, "dagrun_budget_bytes", -1)) != expected_budget
            or int(getattr(stats, "max_bytes", -1))
            != int(getattr(self._lease, "max_bytes", -2))
            or int(getattr(self._lease, "max_bytes", 0)) > expected_budget
            or not fingerprint
        ):
            raise BudgetAccountingError(
                "SofaScore lease stats do not match the local policy provenance"
            )
        if self.allocation is not None and (
            str(getattr(stats, "plan_digest", ""))
            != self.workload_plan.plan_digest
            or str(getattr(stats, "allocation_id", ""))
            != self.allocation.allocation_id
            or str(getattr(stats, "allocation_task_id", ""))
            != self.allocation.task_id
            or str(getattr(stats, "allocation_scope", ""))
            != self.allocation.scope
            or str(getattr(stats, "allocation_class", ""))
            != self.allocation.workload_class
            or int(getattr(stats, "allocation_batch_index", -1))
            != self.allocation.batch_index
            or tuple(getattr(stats, "allocation_units", ()))
            != self.allocation.units
            or int(getattr(stats, "allocation_budget_bytes", -1))
            != self.allocation.budget_bytes
            or str(getattr(stats, "base_run_id", "")) != self.base_run_id
            or str(getattr(stats, "workload_phase", ""))
            != self.workload_phase
            or str(getattr(stats, "phase_plan_digest", ""))
            != self.workload_plan.plan_digest
        ):
            raise BudgetAccountingError(
                "SofaScore lease stats do not match the signed allocation"
            )
        reported_repins = int(getattr(stats, "upstream_repins", 0) or 0)
        if (
            self._upstream_fingerprint is not None
            and fingerprint != self._upstream_fingerprint
            and reported_repins <= self._observed_upstream_repins
        ):
            # A fingerprint drift is legal only as the proxy's dead-exit
            # failover (#946, #1247 A2), whose proof is a strictly increased
            # ``upstream_repins`` counter: the filter re-pins only while every
            # provider down-byte it billed is provably complete — none at all,
            # or a rejected CONNECT response metered to EOF/Content-Length — so
            # a repins increment still certifies that no capture payload was
            # split across exits, even when the client first observes the drift
            # after the successful attempt billed bytes (mid-request transparent
            # failover).  A drift without that increment — including against an
            # old proxy that does not report the field — stays fail-closed.
            raise BudgetAccountingError(
                "SofaScore sticky lease changed residential upstream"
            )
        self._upstream_fingerprint = fingerprint
        # Monotonic: a stale/lower counter must never re-open the drift window.
        self._observed_upstream_repins = max(
            self._observed_upstream_repins, reported_repins
        )
        return stats

    @staticmethod
    def _source_path(url: str) -> str:
        parsed = urlsplit(str(url))
        if (
            parsed.scheme != "https"
            or parsed.hostname not in _ALLOWED_SOURCE_HOSTS
            or not parsed.path.startswith("/api/v1/")
            or parsed.query
            or parsed.fragment
        ):
            raise ValueError("live transport accepts exact official SofaScore API URLs")
        return parsed.path

    def _ensure_capture(self) -> tuple[int, int]:
        """Return ``(new_sessions, new_navigations)`` after warm/re-warm."""

        if self._capture is None:
            if self._broken:
                raise TransportError(
                    "the logical task's only Camoufox session is unavailable",
                    provider_bytes=0,
                    retryable=False,
                )
            self._capture_cm = self._new_capture()
            # Only a browser-backed capture counts as a browser session; adaptive
            # captures expose a monotonic ``_browser_session_count`` counter.
            self._browser_started = (
                False
                if hasattr(self._capture_cm, "_browser_session_count")
                else bool(getattr(self._capture_cm, "used_browser", True))
            )
            self._browser_reported = False
            try:
                self._capture = self._capture_cm.__enter__()
                self._capture.warm_exact_json(self.canonical_url)
                if self.exit_probe_enabled:
                    self._proxy_exit_hash = hash_proxy_exit(
                        self._capture.probe_proxy_exit()
                    )
            except (ProxyConnectivityError, AnchorChallengeError):
                # The residential exit died; the browser runtime is fine.  Tear
                # it down and drop the session so the next attempt cold-starts a
                # fresh dial through the same lease.  ``_broken`` stays False, so
                # ``request`` reports ``retryable=True``.
                self._teardown_capture()
                raise
            except BaseException:
                self._broken = True
                raise
            self._needs_rewarm = False
            if hasattr(self._capture, "_browser_session_count"):
                return 0, int(getattr(self._capture, "_navigation_count", 0) or 0)
            used_browser = bool(getattr(self._capture, "used_browser", True))
            if not used_browser:
                self._browser_started = False
                self._browser_reported = False
                return 0, 0
            sessions = int(self._browser_started and not self._browser_reported)
            self._browser_reported = self._browser_reported or bool(sessions)
            return sessions, 1
        if self._needs_rewarm:
            before = int(getattr(self._capture, "_navigation_count", 0) or 0)
            try:
                self._capture.warm_exact_json(self.canonical_url)
            except (ProxyConnectivityError, AnchorChallengeError):
                # Same dead-exit recovery for a challenge re-warm: drop the
                # session so the retry cold-starts, without latching ``_broken``.
                self._teardown_capture()
                raise
            self._needs_rewarm = False
            after = int(getattr(self._capture, "_navigation_count", 0) or 0)
            return 0, max(0, after - before)
        return 0, 0

    def _teardown_capture(self) -> None:
        """Best-effort browser teardown that leaves the transport re-launchable."""
        active = self._capture if self._capture is not None else self._capture_cm
        if active is not None:
            if hasattr(active, "_browser_session_count"):
                self._last_teardown_browser_sessions = max(
                    self._last_teardown_browser_sessions,
                    int(getattr(active, "_browser_session_count", 0) or 0),
                )
            self._last_teardown_navigations = max(
                self._last_teardown_navigations,
                int(getattr(active, "_navigation_count", 0) or 0),
            )
        if self._capture_cm is not None:
            try:
                self._capture_cm.__exit__(None, None, None)
            except Exception:  # noqa: BLE001 — teardown must not mask the retry
                pass
        self._capture = None
        self._capture_cm = None

    def _sync_sealed_tails(
        self, stats: Any, *, allow_unsealed_tail: bool = False
    ) -> None:
        """Charge only append-only observations from the previous tail owner."""
        if self._tail_accounting_failed:
            raise BudgetAccountingError("SofaScore tail accounting previously failed")
        stats = self._validate_stats(stats)
        server_map = {
            endpoint: list(values)
            for endpoint, values in stats.endpoint_request_provider_bytes.items()
        }
        extra: list[tuple[str, int]] = []
        for endpoint in set(server_map) | set(self._endpoint_request_provider_bytes):
            old = self._endpoint_request_provider_bytes.get(endpoint, [])
            values = server_map.get(endpoint, [])
            if values[:len(old)] != old:
                raise BudgetAccountingError("sealed SofaScore endpoint observations changed")
            additions = values[len(old):]
            if additions and endpoint != self._tail_endpoint:
                raise BudgetAccountingError("sealed SofaScore tail has no known endpoint owner")
            extra.extend((endpoint, amount) for amount in additions)
        map_total = sum(sum(values) for values in server_map.values())
        expected_accounted = self._accounted_provider_bytes + sum(
            amount for _, amount in extra
        )
        if allow_unsealed_tail:
            if (
                map_total > stats.total_bytes
                or expected_accounted > stats.total_bytes
                or map_total != expected_accounted
            ):
                raise BudgetAccountingError(
                    "sealed SofaScore endpoint map does not equal meter"
                )
        elif map_total != stats.total_bytes or expected_accounted != stats.total_bytes:
            raise BudgetAccountingError("sealed SofaScore endpoint map does not equal meter")
        budget_error: Optional[ProxyBudgetExceeded] = None
        for endpoint, amount in extra:
            if budget_error is None:
                try:
                    self.engine.charge_provider_tail(endpoint, amount)
                except ProxyBudgetExceeded as exc:
                    budget_error = exc
                except BaseException:
                    # The local ledger may have committed before reporting an I/O
                    # failure. Close must never retry the same ambiguous charge.
                    self._tail_accounting_failed = True
                    raise
            self._endpoint_request_provider_bytes.setdefault(endpoint, []).append(amount)
            self._accounted_provider_bytes += amount
        self._last_stats = stats
        if budget_error is not None:
            raise budget_error

    def prepare_provider_request(self, spec: Any) -> None:
        """Seal the old tail before the engine reserves the next endpoint budget."""
        begin = getattr(self._client, "begin_endpoint_with_stats", None)
        if self.mode != "production" or not callable(begin):
            return
        if self._prepared_boundary is not None:
            if self._prepared_boundary[:2] == (spec.key.endpoint, self._source_path(spec.url)):
                return
            raise BudgetAccountingError("SofaScore endpoint boundary is already prepared")
        path = self._source_path(spec.url)
        try:
            boundary, stats = begin(self._lease, spec.key.endpoint, endpoint_path=path)
        except (BudgetAccountingError, ProxyBudgetExceeded):
            raise
        except SofascoreLeaseError as exc:
            lease_lost = (
                isinstance(exc, SofascoreLeaseRejected)
                and exc.code in _LEASE_LOST_CODES
            )
            if not lease_lost:
                raise TransportError(
                    f"SofaScore control channel failed before fetch for {path}: "
                    f"{self._safe_error(exc)}",
                    provider_bytes=0,
                    retryable=True,
                    source_requests=0,
                    control_channel_failure=isinstance(
                        exc, SofascoreLeaseControlUnavailable
                    ),
                ) from None
            self.lease_lost = self._safe_error(exc)
            after = self.close_lost_lease()
            if self._retains_tail_owner and getattr(
                after, "endpoint_request_provider_bytes", None
            ):
                self._sync_sealed_tails(after, allow_unsealed_tail=True)
            after_total = int(after.total_bytes)
            if after_total < self._accounted_provider_bytes:
                raise BudgetAccountingError(
                    "SofaScore lease provider counter moved backwards"
                )
            delta = after_total - self._accounted_provider_bytes
            if delta > 0:
                owner = self._tail_endpoint or spec.key.endpoint
                try:
                    self.engine.charge_provider_tail(owner, delta)
                except ProxyBudgetExceeded:
                    self._endpoint_request_provider_bytes.setdefault(
                        owner, []
                    ).append(delta)
                    self._accounted_provider_bytes += delta
                    self._last_stats = after
                    raise
                except BaseException:
                    self._tail_accounting_failed = True
                    raise
                self._endpoint_request_provider_bytes.setdefault(
                    owner, []
                ).append(delta)
                self._accounted_provider_bytes += delta
            self._last_stats = after
            raise TransportError(
                f"warmed SofaScore request failed for {path}: {self._safe_error(exc)}",
                provider_bytes=0,
                retryable=False,
                source_requests=0,
            ) from None
        self._retains_tail_owner = True
        self._prepared_boundary = (spec.key.endpoint, path, boundary)
        try:
            self._sync_sealed_tails(stats)
        except BaseException as sync_exc:
            try:
                self.abort_prepared_request()
            except SofascoreLeaseError:
                pass
            except ProxyBudgetExceeded:
                if not isinstance(sync_exc, ProxyBudgetExceeded):
                    raise
            raise

    def abort_prepared_request(self) -> None:
        """Close a prepared endpoint boundary when local authorization aborts."""
        prepared = self._prepared_boundary
        if prepared is None:
            return
        self._prepared_boundary = None
        if self._tail_accounting_failed:
            return
        endpoint, _path, boundary = prepared
        if self._client is None or self._lease is None:
            return
        after = self._validate_stats(
            self._client.finish_endpoint(self._lease, boundary)
        )
        after_total = int(after.total_bytes)
        if after_total < self._accounted_provider_bytes:
            raise BudgetAccountingError(
                "SofaScore lease provider counter moved backwards"
            )
        delta = after_total - self._accounted_provider_bytes
        budget_error: Optional[ProxyBudgetExceeded] = None
        if delta > 0:
            try:
                self.engine.charge_provider_tail(endpoint, delta)
            except ProxyBudgetExceeded as exc:
                budget_error = exc
            except BaseException:
                self._tail_accounting_failed = True
                raise
        self._endpoint_request_provider_bytes.setdefault(
            endpoint, []
        ).append(delta)
        self._accounted_provider_bytes += delta
        self._last_stats = after
        if self._retains_tail_owner:
            self._tail_endpoint = endpoint
        if budget_error is not None:
            raise budget_error

    def request(
        self,
        url: str,
        *,
        provider_budget: Optional[ProviderBudgetToken],
    ) -> HttpPayload:
        if not self._entered or self._closed or self._lease is None:
            raise RuntimeError("SofaScore live transport is not open")
        if provider_budget is None:
            raise BudgetAccountingError(
                "paid SofaScore request reached transport without authorization"
            )
        if provider_budget.run_id != self.engine.run_id:
            raise BudgetAccountingError("SofaScore provider token run mismatch")
        if self._anchor_attempts >= 2:
            raise TransportError(
                "sofascore_anchor_challenge: recovery attempt exhausted",
                provider_bytes=0, retryable=False, source_requests=0,
            )
        if self._anchor_attempts:
            self._anchor_attempts += 1
        path = self._source_path(url)
        try:
            before_stats = self._client.stats(self._lease)
        except SofascoreLeaseError as exc:
            # Nothing was fetched: no provider byte moved for this endpoint,
            # so the reservation closes at zero and the attempt is retried.
            raise TransportError(
                f"SofaScore control channel failed before fetch for {path}: "
                f"{self._safe_error(exc)}",
                provider_bytes=0,
                retryable=True,
                source_requests=0,
                control_channel_failure=isinstance(
                    exc, SofascoreLeaseControlUnavailable
                ),
            ) from None
        before = self._validate_stats(before_stats)
        before_total = int(before.total_bytes)
        if before_total < self._accounted_provider_bytes:
            raise BudgetAccountingError(
                "SofaScore lease provider counter moved backwards"
            )
        request_boundary: Optional[str] = None
        sessions = 0
        navigations = 0
        navigation_before = int(
            getattr(self._capture, "_navigation_count", 0) or 0
        )
        source_before = int(
            getattr(self._capture, "_source_request_count", 0) or 0
        )
        browser_sessions_before = int(
            getattr(self._capture, "_browser_session_count", 0) or 0
        )
        self._last_teardown_browser_sessions = 0
        self._last_teardown_navigations = 0
        try:
            if self._retains_tail_owner:
                prepared = self._prepared_boundary
                if prepared is None or prepared[:2] != (provider_budget.endpoint, path):
                    raise BudgetAccountingError("SofaScore paid request has no prepared owner")
                request_boundary = prepared[2]
                self._prepared_boundary = None
            else:
                request_boundary = self._client.begin_endpoint(
                    self._lease,
                    provider_budget.endpoint,
                    endpoint_path=path,
                )
            sessions, navigations = self._ensure_capture()
            tracks_browser_sessions = hasattr(self._capture, "_browser_session_count")
            used_browser_before = bool(getattr(self._capture, "used_browser", True))
            nav_before = int(getattr(self._capture, "_navigation_count", 0) or 0)
            record = self._capture.fetch_api_json(path)
            nav_after = int(getattr(self._capture, "_navigation_count", 0) or 0)
            navigations += max(0, nav_after - nav_before)
            if tracks_browser_sessions:
                browser_sessions_after = int(
                    getattr(self._capture, "_browser_session_count", 0) or 0
                )
                sessions = max(0, browser_sessions_after - browser_sessions_before)
            elif (
                not used_browser_before
                and bool(getattr(self._capture, "used_browser", False))
                and not self._browser_reported
            ):
                self._browser_started = True
                sessions += 1
                self._browser_reported = True
        except (BudgetAccountingError, ProxyBudgetExceeded):
            raise
        except BaseException as exc:
            if isinstance(exc, AnchorChallengeError) and not self._anchor_attempts:
                self._anchor_attempts = 1
            active_capture = self._capture if self._capture is not None else self._capture_cm
            if active_capture is not None and hasattr(active_capture, "_browser_session_count"):
                browser_sessions_after = int(
                    getattr(active_capture, "_browser_session_count", 0) or 0
                )
                sessions = max(0, browser_sessions_after - browser_sessions_before)
            elif self._last_teardown_browser_sessions > 0:
                sessions = max(
                    sessions,
                    max(0, self._last_teardown_browser_sessions - browser_sessions_before),
                )
            else:
                if bool(getattr(active_capture, "used_browser", self._browser_started)):
                    self._browser_started = True
                if self._browser_started and not self._browser_reported:
                    sessions = 1
                    self._browser_reported = True
            navigation_after = max(
                int(getattr(self._capture, "_navigation_count", navigation_before) or 0),
                self._last_teardown_navigations,
            )
            # ``_ensure_capture`` normally returns the warm-up delta.  When the
            # warm itself fails, it cannot return, but the attempted navigation
            # and started browser still consumed provider traffic and must not
            # disappear from failure metrics.
            navigations = max(
                navigations,
                max(0, navigation_after - navigation_before),
                exc.navigations if isinstance(exc, AnchorChallengeError) else 0,
            )
            source_after = int(
                getattr(self._capture, "_source_request_count", source_before) or 0
            )
            # A latched lease refuses its next endpoint boundary with 409
            # endpoint_concurrent (one gateway message for closed/expired/
            # busy).  Retrying the same lease can only repeat the refusal.
            lease_lost = (
                isinstance(exc, SofascoreLeaseRejected)
                and exc.code in _LEASE_LOST_CODES
            )
            if lease_lost:
                self.lease_lost = self._safe_error(exc)
            try:
                if request_boundary is not None:
                    after = self._validate_stats(
                        self._client.finish_endpoint(
                            self._lease,
                            request_boundary,
                        )
                    )
                    request_boundary = None
                elif lease_lost:
                    after = self.close_lost_lease()
                else:
                    after = self._validate_stats(self._client.stats(self._lease))
                # Include bytes that arrived after the previous endpoint's
                # meter read.  They travelled through this logical run's lease
                # and therefore must be charged to an authorised endpoint.
                after_total = int(after.total_bytes)
                if (
                    after_total < before_total
                    or after_total < self._accounted_provider_bytes
                ):
                    raise BudgetAccountingError(
                        "SofaScore lease provider counter moved backwards"
                    )
                provider_bytes = after_total - self._accounted_provider_bytes
                self._last_stats = after
                self._accounted_provider_bytes += provider_bytes
                self._endpoint_request_provider_bytes.setdefault(
                    provider_budget.endpoint, []
                ).append(provider_bytes)
                if self._retains_tail_owner:
                    self._tail_endpoint = provider_budget.endpoint
            except BudgetAccountingError:
                # An inconsistent meter (or the revoked lease's unreadable
                # final meter) fails closed; the engine releases the
                # reservation for an untyped error and never retries it.
                raise
            except Exception as meter_exc:  # noqa: BLE001 — typed below
                # The meter stayed unreadable after the control channel's own
                # retries: charge the last exactly known delta (0 without a
                # read) and flag the charge as uncertain.  The counter is
                # never moved backwards; the next readable meter reconciles
                # every byte into the next endpoint's charge.
                provider_bytes = max(
                    0, before_total - self._accounted_provider_bytes
                )
                self._last_stats = before
                self._accounted_provider_bytes += provider_bytes
                self._endpoint_request_provider_bytes.setdefault(
                    provider_budget.endpoint, []
                ).append(provider_bytes)
                accounting_uncertain = True
                meter_channel_failure = isinstance(
                    meter_exc, SofascoreLeaseControlUnavailable
                )
            else:
                accounting_uncertain = False
                meter_channel_failure = False
            raise TransportError(
                f"warmed SofaScore request failed for {path}: {self._safe_error(exc)}",
                provider_bytes=provider_bytes,
                retryable=(not self._broken and not lease_lost
                           and self._anchor_attempts < 2),
                browser_sessions=sessions,
                navigations=navigations,
                source_requests=(exc.source_requests if isinstance(exc, AnchorChallengeError)
                                 else max(0, source_after - source_before)),
                accounting_uncertain=accounting_uncertain,
                control_channel_failure=(
                    meter_channel_failure
                    or isinstance(exc, SofascoreLeaseControlUnavailable)
                ),
            ) from None

        try:
            finished_stats = self._client.finish_endpoint(
                self._lease, request_boundary
            )
        except SofascoreLeaseError as exc:
            # The fetch succeeded, so provider bytes moved, but the endpoint
            # meter did not answer and the boundary may still be open on the
            # gateway.  The lease is done: read its final meter independently
            # (close, then stats) and charge exactly that — but only a meter
            # the gateway proves final (closed, no tunnel, no byte reservation
            # left) is exact.  Otherwise a lower bound is charged (the larger
            # of the non-final meter and the known delta + body bytes) and the
            # batch is NOT re-leased: a relaunch never proceeds on an
            # understated charge (#1218).
            # Count the source request now: closing the lease tears the browser
            # down (``self._capture = None``), which would zero it.
            source_requests = max(
                0,
                int(getattr(self._capture, "_source_request_count", source_before) or 0)
                - source_before,
            )
            try:
                final = self.close_lost_lease()
            except BudgetAccountingError:
                final = None
            if final is not None:
                final_total = int(final.total_bytes)
                if (
                    final_total < before_total
                    or final_total < self._accounted_provider_bytes
                ):
                    raise BudgetAccountingError(
                        "SofaScore lease provider counter moved backwards"
                    ) from None
            lower_bound = max(
                0, before_total - self._accounted_provider_bytes
            ) + _record_body_size(record)
            if (
                final is not None
                and bool(getattr(final, "closed", False))
                and int(getattr(final, "active_tunnels", 1)) == 0
                and int(getattr(final, "reserved_bytes", 1)) == 0
            ):
                provider_bytes = final_total - self._accounted_provider_bytes
                self._last_stats = final
                self.lease_lost = self._safe_error(exc)
                accounting = "exact"
            else:
                provider_bytes = lower_bound
                if final is not None:
                    provider_bytes = max(
                        lower_bound, final_total - self._accounted_provider_bytes
                    )
                self._last_stats = before
                accounting = "estimated"
            self._accounted_provider_bytes += provider_bytes
            self._endpoint_request_provider_bytes.setdefault(
                provider_budget.endpoint, []
            ).append(provider_bytes)
            raise TransportError(
                f"SofaScore control channel failed after fetch for {path} "
                f"(accounting={accounting}): {self._safe_error(exc)}",
                provider_bytes=provider_bytes,
                retryable=False,
                browser_sessions=sessions,
                navigations=navigations,
                source_requests=source_requests,
                accounting_uncertain=accounting == "estimated",
                control_channel_failure=isinstance(
                    exc, SofascoreLeaseControlUnavailable
                ),
            ) from None
        after = self._validate_stats(finished_stats)
        request_boundary = None
        source_requests = max(
            0,
            int(getattr(self._capture, "_source_request_count", source_before) or 0)
            - source_before,
        )
        # Real exhaustion only flags ``budget_exceeded``; the gateway's
        # accounting latch flags it AND closes the lease.  The allocation may
        # still hold budget for a fresh lease (#1218), but this lease's meter
        # is final only after its close.
        revoked = bool(getattr(after, "budget_exceeded", False)) and bool(
            getattr(after, "closed", False)
        )
        if revoked:
            self.lease_lost = "SofaScore proxy lease was revoked by the gateway mid-batch"
            after = self.close_lost_lease()
        after_total = int(after.total_bytes)
        if after_total < before_total or after_total < self._accounted_provider_bytes:
            raise BudgetAccountingError(
                "SofaScore lease provider counter moved backwards"
            )
        provider_bytes = after_total - self._accounted_provider_bytes
        self._last_stats = after
        self._accounted_provider_bytes += provider_bytes
        self._endpoint_request_provider_bytes.setdefault(
            provider_budget.endpoint, []
        ).append(provider_bytes)
        if self._retains_tail_owner:
            self._tail_endpoint = provider_budget.endpoint
        if revoked or bool(getattr(after, "budget_exceeded", False)):
            message = (
                self.lease_lost
                if revoked
                else "SofaScore proxy lease exhausted the logical DAG-run budget"
            )
            raise TransportError(
                message,
                provider_bytes=provider_bytes,
                retryable=False,
                browser_sessions=sessions,
                navigations=navigations,
                source_requests=source_requests,
            )
        if not isinstance(record, dict) or not isinstance(record.get("status"), int):
            raise TransportError(
                f"warmed SofaScore request returned no HTTP response for {path}",
                provider_bytes=provider_bytes,
                retryable=True,
                browser_sessions=sessions,
                navigations=navigations,
                source_requests=source_requests,
            )
        status = int(record["status"])
        self._needs_rewarm = status == 403 or bool(record.get("challenge"))
        # 204/404 can finish an endpoint too. Only retryable HTTP responses
        # keep this recovery episode open; the engine validates empty/error
        # semantics for the exact EndpointSpec before advancing the batch.
        if 200 <= status < 500 and status != 429 and not self._needs_rewarm:
            self._anchor_attempts = 0
        body = record.get("body")
        if isinstance(body, str):
            body = body.encode("utf-8")
        if body is None:
            body = b""
        if not isinstance(body, bytes):
            raise TransportError(
                f"warmed SofaScore response body is not exact bytes for {path}",
                provider_bytes=provider_bytes,
                retryable=False,
                browser_sessions=sessions,
                navigations=navigations,
                source_requests=source_requests,
            )
        return HttpPayload(
            status_code=status,
            body=body,
            headers=dict(record.get("headers") or {}),
            provider_bytes=provider_bytes,
            browser_sessions=sessions,
            navigations=navigations,
            source_requests=source_requests,
        )

    def close(self, *, completed: bool = False) -> Any:
        if self._closed:
            return self._last_stats
        # Revoke the paid data plane first. The filter drains/counts and closes
        # every tunnel before returning final stats, so subsequent local browser
        # teardown cannot emit unowned TLS close traffic through the provider.
        final = None
        lease_error: Optional[BaseException] = None
        if self._client is not None and self._lease is not None:
            try:
                tail_budget_error: Optional[ProxyBudgetExceeded] = None
                if self._retains_tail_owner:
                    drained = self._validate_stats(self._client.drain(self._lease))
                    if (not drained.closed or drained.active_tunnels or drained.reserved_bytes):
                        raise BudgetAccountingError("SofaScore tail meter is not final")
                    try:
                        self._sync_sealed_tails(drained)
                    except ProxyBudgetExceeded as exc:
                        tail_budget_error = exc
                final = self._validate_stats(
                    self._client.close(
                        self._lease,
                        endpoint_request_provider_bytes=(
                            self._endpoint_request_provider_bytes
                        ),
                        completed=completed and tail_budget_error is None,
                        proxy_exit_hash=self._proxy_exit_hash,
                    )
                )
                if self._retains_tail_owner and (
                    int(final.total_bytes) != self._accounted_provider_bytes
                    or {
                        endpoint: list(values)
                        for endpoint, values in final.endpoint_request_provider_bytes.items()
                    } != self._endpoint_request_provider_bytes
                ):
                    raise BudgetAccountingError("SofaScore final close changed the sealed meter")
                self._last_stats = final
                if tail_budget_error is not None:
                    raise tail_budget_error
            except BaseException as exc:
                lease_error = exc
        capture_error = None
        if self._capture_cm is not None:
            try:
                self._capture_cm.__exit__(None, None, None)
            except Exception as exc:  # browser teardown must not hide accounting
                capture_error = exc
        self._capture = None
        self._capture_cm = None
        self._closed = True
        if lease_error is not None:
            raise lease_error
        if final is not None:
            total = int(final.total_bytes)
            if total != self._accounted_provider_bytes:
                raise BudgetAccountingError(
                    "unattributed SofaScore provider traffic after browser close: "
                    f"meter={total}, endpoints={self._accounted_provider_bytes}"
                )
            if bool(getattr(final, "budget_exceeded", False)):
                raise ProxyBudgetExceeded(
                    "SofaScore proxy lease exceeded the logical DAG-run budget"
                )
        if capture_error is not None:
            raise RuntimeError(
                "SofaScore browser teardown failed: "
                + self._safe_error(capture_error)
            ) from None
        return final

    def close_lost_lease(self) -> Any:
        """Close the revoked lease now and return its FINAL meter.

        The meter that exposed the loss is not final: while closing a latched
        lease the gateway still reads the provider tail behind the last
        endpoint boundary.  The close itself is refused (409
        ``lease_close_pending``), but the lease's stats stay readable until
        the reaper finalizes it, and that read is what this batch is charged
        before any fresh lease is taken.  An unreadable final meter is an
        accounting failure, never a relaunch.
        """
        try:
            self.close(completed=False)
        except Exception as exc:  # noqa: BLE001 — the final meter below is the verdict
            log.warning(
                "revoked SofaScore lease did not close cleanly: %s",
                self._safe_error(exc),
            )
        try:
            return self._validate_stats(self._client.stats(self._lease))
        except Exception as exc:  # noqa: BLE001 — typed for the engine's ledger
            raise BudgetAccountingError(
                "final meter of the revoked SofaScore lease is unavailable: "
                + self._safe_error(exc)
            ) from None
        finally:
            close_session = getattr(self._client, "close_session", None)
            if callable(close_session):
                close_session()

    def __exit__(self, exc_type, exc_val, exc_tb) -> bool:
        try:
            self.close(completed=exc_type is None)
        except Exception:
            if exc_type is None:
                raise
        finally:
            close_session = getattr(self._client, "close_session", None)
            if callable(close_session):
                close_session()
        return False

    def provider_snapshot(self) -> dict[str, int | bool | str | None]:
        stats = self._last_stats
        if stats is None:
            return {
                "provider_up_bytes": 0,
                "provider_down_bytes": 0,
                "provider_total_bytes": 0,
                "provider_budget_bytes": self.hard_run_bytes,
                "provider_run_cap_bytes": self.signed_run_cap_bytes,
                "parent_run_cap_bytes": self.signed_run_cap_bytes,
                "parent_run_spent_provider_bytes": 0,
                "provider_budget_exceeded": False,
                "proxy_exit_hash": self._proxy_exit_hash,
            }
        return {
            "provider_up_bytes": int(stats.up_bytes),
            "provider_down_bytes": int(stats.down_bytes),
            "provider_total_bytes": int(stats.total_bytes),
            "provider_budget_bytes": (
                self.allocation.budget_bytes
                if self.allocation is not None
                else int(stats.dagrun_budget_bytes)
            ),
            "provider_run_cap_bytes": int(stats.dagrun_budget_bytes),
            "parent_run_cap_bytes": int(
                getattr(stats, "parent_run_cap_bytes", stats.dagrun_budget_bytes)
            ),
            "parent_run_spent_provider_bytes": int(
                getattr(stats, "parent_run_spent_provider_bytes", stats.total_bytes)
            ),
            "provider_budget_exceeded": bool(stats.budget_exceeded),
            "proxy_exit_hash": self._proxy_exit_hash,
        }


class _AllocationBudgetView:
    """Give each signed allocation its own local SharedBudgetLedger run key."""

    def __init__(
        self,
        wrapped: Any,
        *,
        plan: SignedDagRunPlan,
        allocation: WorkloadAllocation,
    ) -> None:
        if wrapped is None:
            raise BudgetAccountingError("signed paid allocation has no local budget")
        parent_artifact_id = str(
            getattr(
                wrapped.policy,
                "parent_artifact_id",
                getattr(wrapped.policy, "artifact_id", ""),
            )
        )
        workload_class = getattr(wrapped.policy, "workload_class", None)
        if (
            parent_artifact_id != plan.artifact_id
            or int(getattr(wrapped.policy, "hard_run_bytes", 0))
            != allocation.budget_bytes
            or (
                workload_class is not None
                and str(workload_class) != allocation.workload_class
            )
        ):
            raise BudgetAccountingError(
                "local budget policy differs from signed allocation provenance"
            )
        self._wrapped = wrapped
        self._plan_run_id = plan.run_id
        self._allocation_run_id = f"{plan.run_id}::{allocation.allocation_id}"
        self.policy = SimpleNamespace(
            artifact_id=plan.artifact_id,
            hard_run_bytes=allocation.budget_bytes,
        )

    def _run(self, run_id: str) -> str:
        if str(run_id) != self._plan_run_id:
            raise BudgetAccountingError("capture engine run differs from signed plan")
        return self._allocation_run_id

    def reserve(self, run_id: str, endpoint: str):
        return self._wrapped.reserve(self._run(run_id), endpoint)

    def finish(self, run_id: str, token: str, **kwargs):
        return self._wrapped.finish(self._run(run_id), token, **kwargs)

    def cancel(self, run_id: str, token: str):
        return self._wrapped.cancel(self._run(run_id), token)


def _allocation_budget_view(
    engine: SofaScoreCaptureEngine,
    workload_plan: Optional[SignedDagRunPlan | Mapping[str, Any]],
    allocation_id: str,
) -> tuple[Any, Optional[SignedDagRunPlan], Optional[WorkloadAllocation]]:
    if workload_plan is None:
        return engine.budget, None, None
    if isinstance(workload_plan, SignedDagRunPlan):
        plan = workload_plan
    else:
        plan = SignedDagRunPlan.from_dict(workload_plan)
    try:
        allocation = next(
            item for item in plan.allocations if item.allocation_id == allocation_id
        )
    except StopIteration as exc:
        raise ValueError("allocation_id is absent from signed workload plan") from exc
    return (
        _AllocationBudgetView(engine.budget, plan=plan, allocation=allocation),
        plan,
        allocation,
    )


def capture_live_specs(
    runtime: Any,
    specs: Sequence[Any],
    *,
    canonical_url: str,
    scope: str,
    entity: str,
    workload_plan: Optional[SignedDagRunPlan | Mapping[str, Any]] = None,
    allocation_id: str = "",
    attempt_id: Optional[str] = None,
    transport_factory: Callable[..., LeaseBackedCamoufoxTransport] = (
        LeaseBackedCamoufoxTransport
    ),
    tolerate_schema_error: bool = False,
) -> tuple[list[Any], dict[str, Any]]:
    """Capture a deterministic spec sequence through one lease/browser.

    An empty plan is an exact no-op and returns before the transport factory is
    touched.  A successful normalized payload is intentionally nonterminal until
    its Bronze MERGE (``DeferredMaterialization``); every other nonterminal result
    aborts the task before another paid endpoint is attempted.
    ``tolerate_schema_error`` (#1352, player phase) keeps a ``schema_error``
    record as a per-record reject and moves on to the next spec.
    """

    if not specs:
        return [], _zero_traffic()
    engine = runtime.engine
    ordered_specs = list(specs)
    keys = [spec.key for spec in ordered_specs]
    if len(keys) != len(set(keys)):
        raise ValueError("SofaScore live capture plan has duplicate manifest keys")
    captured_by_key: dict[Any, Any] = {}
    network_specs: list[Any] = []
    prewarmed: dict[Any, tuple[str, Any]] = {}
    prewarm_specs = [
        spec
        for spec in ordered_specs
        if spec.supported
        and not bool(
            (existing := engine.manifest_store.get(spec.key)) and existing.is_terminal
        )
    ]
    if len(prewarm_specs) > 1 and hasattr(engine.raw_store, "load_bytes"):
        from concurrent.futures import ThreadPoolExecutor
        from scrapers.sofascore.raw_store import RawPayloadNotFound

        def _prewarm(spec: Any) -> tuple[str, Any]:
            try:
                _, raw = engine.raw_store.load_bytes(spec.raw_target)
            except RawPayloadNotFound:
                return ("miss", None)
            except Exception as exc:
                # Re-raised deterministically during the sequential loop below.
                return ("err", exc)
            return ("ok", raw)

        with ThreadPoolExecutor(max_workers=min(8, len(prewarm_specs))) as pool:
            for spec, outcome in zip(prewarm_specs, pool.map(_prewarm, prewarm_specs)):
                prewarmed[spec.key] = outcome
    for spec in ordered_specs:
        existing = engine.manifest_store.get(spec.key)
        replayable = bool(existing and existing.is_terminal) or not spec.supported
        if not replayable:
            if spec.key in prewarmed:
                state_tag, value = prewarmed[spec.key]
                if state_tag == "err":
                    raise value
                raw = value if state_tag == "ok" else None
            else:
                try:
                    _, raw = engine.raw_store.load_bytes(spec.raw_target)
                except Exception as exc:
                    # Only the store's explicit miss is a network requirement;
                    # corrupt/unreadable retained raw must fail rather than be paid
                    # for again and silently overwrite evidence.
                    from scrapers.sofascore.raw_store import RawPayloadNotFound

                    if isinstance(exc, RawPayloadNotFound):
                        raw = None
                    else:
                        raise
            replayable = bool(raw and spec.raw_replays_offline(raw.http_status))
        if replayable:
            result = engine.capture(spec)
            _require_publishable(result, tolerate_schema_error=tolerate_schema_error)
            captured_by_key[spec.key] = result
        else:
            network_specs.append(spec)
    if not network_specs:
        return [captured_by_key[spec.key] for spec in ordered_specs], _zero_traffic()
    metrics_before = engine.metrics.snapshot()
    previous_budget = engine.budget
    previous_run_id = engine.run_id
    previous_task_id = engine.task_id
    allocation_budget, normalized_plan, normalized_allocation = _allocation_budget_view(
        engine,
        workload_plan,
        allocation_id,
    )
    previous_transport = engine.transport
    engine.budget = allocation_budget
    if normalized_plan is not None and normalized_allocation is not None:
        engine.run_id = normalized_plan.run_id
        engine.task_id = normalized_allocation.task_id
    pending = list(network_specs)
    leases: list[Any] = []
    lost_provider: Optional[Mapping[str, Any]] = None
    relaunches = 0

    def run_lease(attempt: Optional[str], *, acquire_attempts: int) -> None:
        with ExitStack() as stack:
            for acquire in range(1, acquire_attempts + 1):
                transport = transport_factory(
                    engine,
                    canonical_url=canonical_url,
                    scope=scope,
                    entity=entity,
                    workload_plan=normalized_plan,
                    allocation_id=allocation_id,
                    attempt_id=attempt,
                )
                leases.append(transport)
                try:
                    stack.enter_context(transport)
                except SofascoreLeaseRejected as exc:
                    if (
                        exc.code not in _LEASE_LOST_CODES
                        or acquire == acquire_attempts
                    ):
                        raise
                    # The reaper has not reclaimed the lost lease's slot yet.
                    _relaunch_sleep(_REACQUIRE_STEP_SECONDS)
                    continue
                break
            engine.transport = transport
            while pending:
                result = engine.capture(pending[0])
                # A wrapping transport (the paid canary's recorder) delegates
                # to the production adapter without exposing the flag; it
                # never re-leases, so a missing attribute means "not lost".
                if getattr(transport, "lease_lost", None) and not relaunches:
                    raise _LeaseLost(
                        transport.lease_lost, transport.provider_snapshot()
                    )
                _require_publishable(
                    result, tolerate_schema_error=tolerate_schema_error
                )
                captured_by_key[pending[0].key] = result
                del pending[0]

    # One lease per batch, plus at most ONE re-lease when the gateway revokes
    # it mid-batch (accounting latch, #1218): close the dead lease/browser,
    # wait past the reaper grace, then continue from the first pending spec.
    # Budget verdicts (ProxyBudgetExceeded/BudgetAccountingError) never retry.
    try:
        attempt = attempt_id
        while True:
            try:
                run_lease(
                    attempt,
                    acquire_attempts=_REACQUIRE_ATTEMPTS if relaunches else 1,
                )
            except (_LeaseLost, SofascoreLeaseRejected) as exc:
                lost = leases[-1]
                if getattr(lost, "mode", "") != "production" or not _lease_lost(exc):
                    raise
                if not pending:
                    # The gateway refused a clean close after the last spec (a
                    # tail latch, 409 lease_close_pending).  Every spec is
                    # captured, so nothing is left to re-lease — but the final
                    # meter must still equal what the endpoints were charged:
                    # a tail behind the last boundary has no payer any more.
                    charged = int(lost.provider_snapshot()["provider_total_bytes"])
                    final = int(lost.close_lost_lease().total_bytes)
                    if final != charged:
                        raise BudgetAccountingError(
                            "unattributed SofaScore provider traffic after the "
                            f"lease was lost at close: meter={final}, "
                            f"endpoints={charged}"
                        ) from exc
                    log.warning(
                        "SofaScore lease %s was lost while closing a complete "
                        "batch: %s",
                        getattr(lost, "attempt_id", ""),
                        exc,
                    )
                    break
                if relaunches:
                    raise
                relaunches = 1
                if isinstance(exc, _LeaseLost):
                    lost_provider = exc.provider
                log.warning(
                    "SofaScore lease lost with %d/%d specs pending (%s); "
                    "re-leasing in %ds",
                    len(pending),
                    len(network_specs),
                    exc,
                    _RELEASE_WAIT_SECONDS,
                )
                _relaunch_sleep(_RELEASE_WAIT_SECONDS)
                attempt = f"{lost.attempt_id}:relaunch1"
                continue
            break
    finally:
        engine.transport = previous_transport
        engine.budget = previous_budget
        engine.run_id = previous_run_id
        engine.task_id = previous_task_id
    traffic = _live_traffic(
        engine,
        metrics_before,
        leases[-1],
        lost_provider=lost_provider,
        lease_relaunches=relaunches,
    )
    return [captured_by_key[spec.key] for spec in ordered_specs], traffic


class _LeaseLost(RuntimeError):
    """The gateway revoked the live lease while specs were still pending."""

    def __init__(self, reason: str, provider: Mapping[str, Any]) -> None:
        super().__init__(reason)
        # Final meter of the lost lease, read after its close: exactly the
        # bytes the engine was charged for it, provider tail included.
        self.provider = dict(provider)


def _lease_lost(exc: BaseException) -> bool:
    if isinstance(exc, _LeaseLost):
        return True
    return isinstance(exc, SofascoreLeaseRejected) and exc.code in _LEASE_LOST_CODES


def _require_publishable(result: Any, *, tolerate_schema_error: bool = False) -> None:
    manifest = result.manifest
    deferred = (
        manifest.status.value == "retryable_failure"
        and manifest.error_type == "DeferredMaterialization"
    )
    rejected = tolerate_schema_error and manifest.status.value == "schema_error"
    if not manifest.is_terminal and not deferred and not rejected:
        raise RuntimeError(
            "SofaScore endpoint did not reach a publishable state: "
            f"{manifest.key.stable_id()} status={manifest.status.value} "
            f"error={manifest.error_type}: {manifest.error_message}"
        )


def _live_traffic(
    engine: SofaScoreCaptureEngine,
    before: dict[str, Any],
    transport: LeaseBackedCamoufoxTransport,
    *,
    lost_provider: Optional[Mapping[str, Any]] = None,
    lease_relaunches: int = 0,
) -> dict[str, Any]:
    """Return the exact provider breakdown for this one lease only."""

    current = engine.metrics.snapshot()
    traffic = dict(current)
    # One capture engine is intentionally reused by every signed allocation in
    # a logical run.  Its snapshot is cumulative, while this function's return
    # value is a single lease/batch report later summed by the runner.  Return
    # deltas for every additive counter or batches would be counted as
    # 1 + 2 + ... + N sessions/requests instead of exactly N.
    additive_fields = (
        "endpoints",
        "request_count",
        "endpoint_request_count",
        "source_request_count",
        "browser_sessions",
        "navigations",
        "cache_hits",
        "replay_hits",
        "http_429",
        "control_channel_failures",
        "accounting_uncertain",
        "row_count",
        "completed_matches",
        "completed_players",
    )
    for field in additive_fields:
        traffic[field] = max(
            0,
            int(current.get(field, 0) or 0) - int(before.get(field, 0) or 0),
        )
    traffic["elapsed_seconds"] = max(
        0.0,
        float(current.get("elapsed_seconds", 0.0) or 0.0)
        - float(before.get("elapsed_seconds", 0.0) or 0.0),
    )
    current_status = current.get("status_counts") or {}
    before_status = before.get("status_counts") or {}
    traffic["status_counts"] = {
        status: max(
            0,
            int(current_status.get(status, 0) or 0)
            - int(before_status.get(status, 0) or 0),
        )
        for status in current_status
    }
    completed = traffic["endpoints"] or 1
    terminal = sum(
        traffic["status_counts"].get(status.value, 0)
        for status in (
            ManifestStatus.SUCCESS,
            ManifestStatus.LEGITIMATE_EMPTY,
            ManifestStatus.NOT_SUPPORTED,
        )
    )
    traffic["cache_hit_rate"] = (
        traffic["cache_hits"] + traffic["replay_hits"]
    ) / completed
    traffic["replay_hit_rate"] = traffic["replay_hits"] / completed
    traffic["endpoint_completeness"] = terminal / completed
    elapsed = traffic["elapsed_seconds"]
    traffic["matches_per_second"] = (
        traffic["completed_matches"] / elapsed if elapsed else 0.0
    )
    traffic["players_per_second"] = (
        traffic["completed_players"] / elapsed if elapsed else 0.0
    )
    traffic.update(transport.provider_snapshot())
    if lost_provider is not None:
        # A lease lost mid-batch was reconciled per endpoint up to its final
        # meter; that meter belongs to this batch's paid total alongside the
        # live lease.
        for field in (
            "provider_up_bytes",
            "provider_down_bytes",
            "provider_total_bytes",
        ):
            traffic[field] = int(traffic[field]) + int(
                lost_provider.get(field, 0) or 0
            )
    provider_total = int(traffic["provider_total_bytes"])
    paid_delta = int(current["paid_proxy_bytes"]) - int(
        before["paid_proxy_bytes"]
    )
    if paid_delta != provider_total:
        raise BudgetAccountingError(
            "capture-engine and proxy-lease provider totals disagree: "
            f"engine_delta={paid_delta}, lease={provider_total}"
        )

    previous = before.get("endpoint_request_provider_bytes") or {}
    current: dict[str, list[int]] = {}
    for endpoint, observations in (
        traffic.get("endpoint_request_provider_bytes") or {}
    ).items():
        old = list(previous.get(endpoint) or [])
        values = list(observations)
        if values[: len(old)] != old:
            raise BudgetAccountingError(
                "SofaScore endpoint provider observations changed retroactively"
            )
        delta = values[len(old) :]
        if delta:
            current[endpoint] = delta
    endpoint_totals = {
        endpoint: sum(values) for endpoint, values in current.items()
    }
    if sum(endpoint_totals.values()) != provider_total:
        raise BudgetAccountingError(
            "SofaScore endpoint request bytes do not equal the lease meter"
        )
    traffic["paid_proxy_bytes"] = provider_total
    traffic["paid_proxy_mb"] = provider_total / 1_048_576
    traffic["endpoint_provider_bytes"] = endpoint_totals
    traffic["endpoint_request_provider_bytes"] = current
    traffic["browser_navigations"] = int(traffic.get("navigations", 0))
    traffic["lease_relaunches"] = int(lease_relaunches)
    return traffic


def capture_live_dynamic_specs(
    runtime: Any,
    planner: Callable[[], Any],
    *,
    canonical_url: str,
    scope: str,
    entity: str,
    workload_plan: Optional[SignedDagRunPlan | Mapping[str, Any]] = None,
    allocation_id: str = "",
    attempt_id: Optional[str] = None,
    optional_schema_endpoints: frozenset[str] = frozenset(),
    transport_factory: Callable[..., LeaseBackedCamoufoxTransport] = (
        LeaseBackedCamoufoxTransport
    ),
) -> tuple[list[Any], Any, dict[str, Any]]:
    """Capture a locally expanding raw plan through one paid session.

    ``planner`` must be network-free and return an object with ``specs`` and
    ``missing_raw_keys``.  It is called after every captured batch, allowing a
    stored schedule page or participants payload to reveal the next pages,
    squads and other evidence-derived endpoints.  Repeated missing-key state is
    rejected instead of looping or opening another browser.
    """

    plan = planner()
    if not plan.missing_raw_keys:
        return [], plan, _zero_traffic()
    engine = runtime.engine
    metrics_before = engine.metrics.snapshot()
    previous_budget = engine.budget
    previous_run_id = engine.run_id
    previous_task_id = engine.task_id
    allocation_budget, normalized_plan, normalized_allocation = _allocation_budget_view(
        engine,
        workload_plan,
        allocation_id,
    )
    previous_transport = engine.transport
    captured: list[Any] = []
    seen_states: set[tuple[str, ...]] = set()
    engine.budget = allocation_budget
    if normalized_plan is not None and normalized_allocation is not None:
        engine.run_id = normalized_plan.run_id
        engine.task_id = normalized_allocation.task_id
    try:
        transport = transport_factory(
            engine,
            canonical_url=canonical_url,
            scope=scope,
            entity=entity,
            workload_plan=normalized_plan,
            allocation_id=allocation_id,
            attempt_id=attempt_id,
        )
        with transport:
            engine.transport = transport
            while plan.missing_raw_keys:
                missing = set(plan.missing_raw_keys)
                state = tuple(sorted(key.stable_id() for key in missing))
                if state in seen_states:
                    raise RuntimeError(
                        "SofaScore dynamic capture made no raw-plan progress: "
                        + ", ".join(state)
                    )
                seen_states.add(state)
                batch = [spec for spec in plan.specs if spec.key in missing]
                if {spec.key for spec in batch} != missing:
                    raise RuntimeError(
                        "SofaScore planner exposed missing raw keys without specs"
                    )
                for spec in batch:
                    result = engine.capture(spec)
                    captured.append(result)
                    _require_publishable(
                        result,
                        tolerate_schema_error=(
                            spec.key.endpoint in optional_schema_endpoints
                            # Normalized optional endpoint semantics: the
                            # endpoint opts in regardless of the spec's mode,
                            # but the engine also wraps failed manifest/sink
                            # writes as schema_error — only payload rejection
                            # (never a storage failure) is tolerated.
                            and result.manifest.error_type in {
                                "SchemaValidationError", "RawPayloadSchemaError",
                            }
                        ),
                    )
                plan = planner()
    finally:
        engine.transport = previous_transport
        engine.budget = previous_budget
        engine.run_id = previous_run_id
        engine.task_id = previous_task_id
    traffic = _live_traffic(engine, metrics_before, transport)
    return captured, plan, traffic


__all__ = [
    "LeaseBackedCamoufoxTransport",
    "capture_live_dynamic_specs",
    "capture_live_specs",
    "hash_proxy_exit",
]
