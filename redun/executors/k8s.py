import json
import logging
import os
import random
import re
import threading
import time
import uuid
from collections import OrderedDict, defaultdict
from collections.abc import Callable, Iterator
from datetime import datetime, timezone
from typing import (
    Any,
    Optional,
    TypeVar,
    cast,
)

import kubernetes
import kubernetes.client
from kubernetes.client import CoreV1Api, V1Job, V1Pod
from kubernetes.client.exceptions import ApiException
from urllib3.exceptions import (
    MaxRetryError,
    ProtocolError,
    ProxyError,
    SSLError,
)
from urllib3.exceptions import TimeoutError as URLLib3TimeoutError

from redun.executors import aws_utils, k8s_utils
from redun.executors.base import Executor, register_executor
from redun.executors.code_packaging import package_code, parse_code_package_config
from redun.executors.command import get_oneshot_command, get_script_task_command
from redun.executors.scratch import (
    SCRATCH_HASHES,
    SCRATCH_OUTPUT,
    get_array_scratch_file,
    get_job_scratch_dir,
    get_job_scratch_file,
    parse_job_error,
    parse_job_result,
    write_array_job_scratch_files,
)
from redun.file import File
from redun.job_array import JobArrayer
from redun.logging import logger
from redun.scheduler import Job, Scheduler
from redun.scripting import get_task_command
from redun.task import CacheScope, Task

T = TypeVar("T")
SUCCEEDED = "SUCCEEDED"
FAILED = "FAILED"
ARRAY_JOB_SUFFIX = "array"

# Pod-log retrieval goes through the API-server→kubelet log proxy, which can
# return transient transport errors that are unrelated to the task itself. The
# canonical case is a freshly-provisioned (cold) node briefly serving a bad
# kubelet serving-certificate state on its :10250 endpoint, surfacing as
# "remote error: tls: internal error" (HTTP 500); connection resets and other
# 5xx from the proxy count as the same failure. These must not be mistaken
# for the pod having no logs, so log retrieval is retried a bounded number of
# times with jittered exponential backoff. See COMP-3871.
#
# The retry runs inline in the single job-monitor thread, so its worst-case
# blocking time must stay small. We mirror botocore's default ("legacy") retry
# policy, which the AWS Batch executor relies on for the same class of transient
# errors: 4 retries with a jittered exponential delay of
# ``backoff * random() * 2**attempt`` seconds, bounding total backoff to <15s
# (≈7.5s expected).
DEFAULT_LOG_FETCH_MAX_RETRIES = 4
DEFAULT_LOG_FETCH_BACKOFF = 1.0

# Upper bound on the total backoff a single pod's log fetch could spend
# retrying (worst case ``sum(backoff * 2**attempt for attempt in
# range(max_retries))`` == 1+2+4+8 == 15s, since ``random() < 1``). Used as
# the *aggregate* retry-time budget shared across every pod processed in a
# single monitor cycle (see ``K8SExecutor._log_fetch_budget``), so that a
# node-wide transient issue is bounded in total wall-clock time regardless
# of whether it fails every pod outright or just makes each one flaky.
#
# Known trade-off: reusing the single-pod worst case as the cycle-wide pool
# size means the pool isn't split fairly across pods -- in a node-wide
# incident, one unlucky pod that draws near-max jittered delays on all of
# its own retries can by itself consume the whole 15s, leaving nothing for
# other pods processed later in the same cycle. Those pods are *not*
# revisited: `_process_redun_job` runs once per redun job at its terminal
# transition, so they fall back to the "Failed to parse task logs..." line
# and their logs are lost. This is a deliberate choice: a starved pod ends up
# exactly where `main` left it (which never retried at all, so lost the logs
# too), while pods that do get budget recover theirs -- and the cycle-wide
# bound is what keeps the monitor thread from paying N x 15s of backoff, as
# an unbudgeted per-pod retry would. A fair per-pod split would add meaningful
# complexity for a failure mode (one pod monopolizing the pool) that hasn't
# been observed in practice. Revisit if that changes.
DEFAULT_LOG_FETCH_MAX_BACKOFF_TOTAL = 15.0


class LogFetchRetryBudget:
    """
    Pool of retry-backoff seconds shared by every pod-log fetch in one monitor
    cycle. Only time actually spent sleeping between retries is consumed, so the
    ordinary per-pod work of a large array job does not eat the budget.

    Exhaustion of the budget is a single per-cycle fact -- once ``consume``
    first refuses a request, every other pod still processing this cycle will
    also find the budget spent, so the "budget exhausted" warning is logged
    exactly once (see ``warned``) rather than once per affected pod.
    """

    def __init__(self, seconds: float = DEFAULT_LOG_FETCH_MAX_BACKOFF_TOTAL) -> None:
        self.remaining = seconds
        self.warned = False

    def consume(self, seconds: float) -> Optional[float]:
        """
        Reserves up to ``seconds`` of retry backoff from the pool, returning
        the number of seconds actually granted, or ``None`` if the pool is
        already spent. A request larger than what remains is truncated
        rather than refused, so the budget is never abandoned part-spent.
        Exhaustion is determined by the pool's own state
        (``self.remaining <= 0``), not by whether this particular grant came
        out to zero, so a zero-length request (e.g. ``consume(0.0)``)
        against a non-empty pool is a no-op that returns ``0.0`` rather than
        ``None``.
        """
        if self.remaining <= 0:
            if not self.warned:
                self.warned = True
                logger.warning(
                    "Log-fetch retry budget for this monitor cycle is exhausted; "
                    "remaining pods this cycle will not retry transient log-fetch errors."
                )
            return None
        granted = min(seconds, self.remaining)
        self.remaining -= granted
        return granted


def k8s_submit(
    k8s_client: k8s_utils.K8SClient,
    command: list[str],
    image: str,
    namespace: str,
    job_name: str = "k8s-job",
    array_size: int = 0,
    memory: int = 4,
    vcpus: int = 1,
    gpus: int = 0,
    ephemeral_storage: Optional[str] = None,
    timeout: Optional[int] = None,
    ttl_seconds_after_finished: int = k8s_utils.DEFAULT_TTL_SECONDS_AFTER_FINISHED,
    k8s_labels: Optional[dict[str, str]] = None,
    retries: int = 1,
    service_account_name: str = "default",
    annotations: Optional[dict[str, str]] = None,
    secret_name: Optional[str] = None,
    node_affinity: Optional[dict[str, Any]] = None,
    env: Optional[dict[str, str]] = None,
    volumes: Optional[list[dict[str, Any]]] = None,
    volume_mounts: Optional[list[dict[str, Any]]] = None,
    runtime_class_name: Optional[str] = None,
) -> kubernetes.client.V1Job:
    """Prepares and submits a k8s job to the API server"""
    requests: dict[str, Any] = {
        "memory": f"{memory}G",
        "cpu": vcpus,
    }
    if gpus > 0:
        requests["nvidia.com/gpu"] = gpus
    if ephemeral_storage is not None:
        requests["ephemeral-storage"] = ephemeral_storage
    limits = requests.copy()
    # https://home.robusta.dev/blog/stop-using-cpu-limits
    del limits["cpu"]
    resources = k8s_utils.create_resources(requests, limits)

    k8s_job = k8s_utils.create_job_object(
        name=job_name,
        image=image,
        command=command,
        resources=resources,
        timeout=timeout,
        ttl_seconds_after_finished=ttl_seconds_after_finished,
        labels=k8s_labels,
        service_account_name=service_account_name,
        annotations=annotations,
        secret_name=secret_name,
        node_affinity=node_affinity,
        env=env,
        volumes=volumes,
        volume_mounts=volume_mounts,
        runtime_class_name=runtime_class_name,
    )

    if array_size > 1:
        k8s_job.spec.completions = array_size
        k8s_job.spec.parallelism = array_size
        k8s_job.spec.completion_mode = "Indexed"
        k8s_job.spec.backoff_limit = retries * array_size
    else:
        k8s_job.spec.backoff_limit = retries

    return k8s_utils.create_job(k8s_client, k8s_job, namespace=namespace)


def get_k8s_job_name(prefix: str, job_hash: str, array: bool = False) -> str:
    """
    Return a K8S Job name by either job or job hash.
    """
    return "{}-{}{}".format(prefix, job_hash, f"-{ARRAY_JOB_SUFFIX}" if array else "")


def is_array_job_name(job_name: str) -> bool:
    "Returns true if the job name looks like an array job"
    return job_name.endswith(f"-{ARRAY_JOB_SUFFIX}")


def get_hash_from_job_name(job_name: str) -> Optional[str]:
    """
    Returns the job/task eval_hash that corresponds with a particular job name
    on K8S.
    """
    # Remove array job suffix, if present.
    array_suffix = "-" + ARRAY_JOB_SUFFIX
    job_name = job_name.removesuffix(array_suffix)

    # It's possible we found jobs that are unrelated to the this work based off
    # the job_name_prefix matching when fetching in get_jobs. These jobs will
    # not have hashes so we can ignore them. For a concrete example of this,
    # see:
    #
    #   https://insitro.atlassian.net/browse/DE-2632
    #
    # where a headnode job is running but has no hash so we don't want to
    # interact with that job here. If we don't find a match, consider this a
    # case of the above where we matched unrelated jobs and return None to let
    # callers know this is the case.
    match = re.match(".*-(?P<hash>[^-]+)", job_name)
    if match:
        return match["hash"]

    return None


def get_k8s_job_options(job_options: dict) -> dict:
    """
    Returns K8S-specific job options from general job options.
    """
    keys = [
        "memory",
        "vcpus",
        "gpus",
        "ephemeral_storage",
        "k8s_labels",
        "annotations",
        "service_account_name",
        "retries",
        "timeout",
        "ttl_seconds_after_finished",
        "node_affinity",
        "env",
        "volumes",
        "volume_mounts",
        "runtime_class_name",
    ]
    return {key: job_options[key] for key in keys if key in job_options}


def submit_task(
    k8s_client: k8s_utils.K8SClient,
    image: str,
    namespace: str,
    scratch_prefix: str,
    job: Job,
    a_task: Task,
    args: tuple = (),
    kwargs: dict[str, Any] = {},
    job_options: dict = {},
    array_uuid: Optional[str] = None,
    array_size: int = 0,
    code_file: Optional[File] = None,
    secret_name: Optional[str] = None,
) -> kubernetes.client.V1Job:
    """
    Submit a redun Task to K8S.
    """
    command = get_oneshot_command(
        scratch_prefix,
        job,
        a_task,
        args,
        kwargs,
        job_options=job_options,
        code_file=code_file,
        array_uuid=array_uuid,
    )

    if array_uuid:
        job_hash = array_uuid
    else:
        assert job.eval_hash
        job_hash = job.eval_hash

    # Submit to K8S
    job_name = get_k8s_job_name(
        job_options.get("job_name_prefix", "k8s-job"),
        job_hash,
        array=bool(array_size),
    )
    result = k8s_submit(
        k8s_client,
        command,
        image=image,
        namespace=namespace,
        job_name=job_name,
        array_size=array_size,
        secret_name=secret_name,
        **get_k8s_job_options(job_options),
    )

    return result


def submit_command(
    k8s_client: k8s_utils.K8SClient,
    image: str,
    namespace: str,
    scratch_prefix: str,
    job: Job,
    command: str,
    job_options: dict = {},
    secret_name: Optional[str] = None,
) -> kubernetes.client.V1Job:
    """
    Submit a shell command to K8S
    """
    shell_command = get_script_task_command(
        scratch_prefix,
        job,
        command,
        exit_command="exit 1",
    )

    # Submit to K8S.
    assert job.eval_hash
    job_name = get_k8s_job_name(job_options.get("job_name_prefix", "k8s-job"), job.eval_hash)
    return k8s_submit(
        k8s_client,
        shell_command,
        image=image,
        namespace=namespace,
        job_name=job_name,
        secret_name=secret_name,
        **get_k8s_job_options(job_options),
    )


def k8s_paginate(request_func: Callable) -> Iterator:
    """
    Yields items from a paginated k8s API endpoint.
    """
    token: Optional[str] = None
    while True:
        response = request_func(token)
        if response.items:
            yield from response.items
        if response.metadata._continue:
            token = response.metadata._continue
        else:
            break


def k8s_list_jobs(k8s_client: k8s_utils.K8SClient) -> Iterator[V1Job]:
    """
    Returns active K8S Jobs.
    """
    yield from k8s_paginate(
        lambda _continue: k8s_client.batch.list_job_for_all_namespaces(
            watch=False,
            _continue=_continue,
        ),
    )


def _parse_completed_indexes(completed_indexes_str: Optional[str]) -> set[int]:
    """Parse K8s Job status.completedIndexes string (e.g. '0,1,2-5') into a set of ints."""
    if not completed_indexes_str:
        return set()
    result: set[int] = set()
    for part in completed_indexes_str.split(","):
        part = part.strip()
        if "-" in part:
            start, end = part.split("-", 1)
            result.update(range(int(start), int(end) + 1))
        else:
            result.add(int(part))
    return result


def k8s_describe_jobs(
    k8s_client: k8s_utils.K8SClient,
    job_names: list[str],
    namespace: str,
) -> list[kubernetes.client.V1Job]:
    """
    Returns K8S Job descriptions.
    """
    batch_api = k8s_client.batch
    jobs = []
    for job_name in job_names:
        try:
            jobs.append(batch_api.read_namespaced_job(job_name, namespace=namespace))
        except ApiException:
            # TODO: Decide what to do.
            raise
    return jobs


def is_transient_log_fetch_error(error: BaseException) -> bool:
    """
    Returns True if a pod-log fetch error looks like a transient transport
    failure at the API-server→kubelet log proxy (worth retrying), rather than a
    definitive response such as a 4xx or an empty log.
    """
    # Connection-level failures (resets, broken pipes, timeouts, failed TLS
    # handshakes, exhausted transport retries) raised by the underlying urllib3
    # transport. This deliberately excludes deterministic urllib3 errors such as
    # DecodeError / InvalidHeader / LocationValueError, which will never succeed
    # on retry.
    if isinstance(
        error,
        (ProtocolError, URLLib3TimeoutError, ProxyError, SSLError, MaxRetryError),
    ):
        return True

    if isinstance(error, ApiException):
        # A status of None/0 means the client could not complete the request at
        # all; any 5xx is a proxy/server-side failure. The cold-node kubelet TLS
        # race surfaces as HTTP 500 with a "remote error: tls: internal error"
        # body, which is already covered by the 5xx check.
        status = error.status or 0
        if status == 0 or status >= 500:
            return True

    return False


def get_pod_logs(
    k8s_client: k8s_utils.K8SClient,
    pod: kubernetes.client.V1Pod,
    max_lines: Optional[int] = None,
    max_retries: int = DEFAULT_LOG_FETCH_MAX_RETRIES,
    backoff: float = DEFAULT_LOG_FETCH_BACKOFF,
    budget: Optional[LogFetchRetryBudget] = None,
) -> list[str]:
    """
    Returns the logs of a K8S pod.

    Retrieval is retried up to ``max_retries`` times with jittered exponential
    backoff on transient transport errors from the kubelet log proxy (see
    ``is_transient_log_fetch_error``); non-transient errors are raised
    immediately. The backoff schedule mirrors botocore's default retry policy
    (``backoff * random() * 2**attempt`` seconds).

    ``budget``, if given, is a ``LogFetchRetryBudget`` shared across multiple
    calls (e.g. one per pod processed in a monitor cycle); each retry's delay
    is deducted from it, truncated to whatever remains, and once the pool is
    fully spent retrying stops even if ``max_retries`` has not been reached.
    Only time actually spent sleeping is deducted, so this bounds the
    *aggregate* retry time spent across all callers sharing the budget, not
    just the retries for this one pod. The fact that the cycle's budget is
    exhausted is logged once per cycle by ``budget.consume``, not once per
    pod that subsequently finds it spent.
    """
    kwargs = {}
    if max_lines is not None:
        kwargs["tail_lines"] = max_lines

    attempt = 0
    while True:
        try:
            log_response = k8s_client.core.read_namespaced_pod_log(
                pod.metadata.name,
                namespace=pod.metadata.namespace,
                timestamps=True,
                **kwargs,
            )
            break
        except Exception as error:
            if not is_transient_log_fetch_error(error):
                raise
            if attempt >= max_retries:
                logger.warning(
                    "Exhausted %d retries fetching logs for pod %s, giving up: %s",
                    max_retries,
                    pod.metadata.name,
                    error,
                )
                raise
            delay = backoff * random.random() * (2**attempt)
            if budget is not None:
                granted = budget.consume(delay)
                if granted is None:
                    # The cycle-level "budget exhausted" fact was already
                    # logged (once) by ``budget.consume``. Log per-pod detail
                    # at a lower level so a large array job hitting an
                    # exhausted budget doesn't add another WARNING per pod on
                    # top of that.
                    logger.debug(
                        "Giving up on pod %s: log-fetch retry budget for this "
                        "monitor cycle is exhausted: %s",
                        pod.metadata.name,
                        error,
                    )
                    raise
                delay = granted
            logger.warning(
                "Transient error fetching logs for pod %s (retry %d of %d), retrying in %.1fs: %s",
                pod.metadata.name,
                attempt + 1,
                max_retries,
                delay,
                error,
            )
            time.sleep(delay)
            attempt += 1
    lines = log_response.split("\n")

    # Use latest container status. A pod that failed before any container was
    # created (e.g. a scheduling or image-pull failure) has no container
    # statuses, in which case there is no exit code to report.
    container_statuses = pod.status.container_statuses or []
    state = container_statuses[-1].state.terminated if container_statuses else None
    if state and state.exit_code != 0:
        lines.append(f"Exit {state.exit_code} ({state.reason}): {state.message}")

    return lines


def parse_pod_logs(
    k8s_client: k8s_utils.K8SClient,
    pod: kubernetes.client.V1Pod,
    max_lines: int = 1000,
    budget: Optional[LogFetchRetryBudget] = None,
) -> Iterator[str]:
    """
    Iterates through most recent logs of an K8S Job.
    """
    lines = get_pod_logs(
        k8s_client,
        pod,
        max_lines=max_lines,
        budget=budget,
    )
    if len(lines) < max_lines:
        yield "\n*** Earlier logs are truncated ***\n"
    yield from lines


def get_k8s_job_pods(core_api: CoreV1Api, job_name: str) -> Iterator[V1Pod]:
    """
    Iterates the pods for a k8s job.
    """
    yield from k8s_paginate(
        lambda _continue: core_api.list_pod_for_all_namespaces(
            watch=False,
            label_selector=f"job-name={job_name}",
            _continue=_continue,
        ),
    )


class K8SError(Exception):
    """K8S-specific exception raised when a k8s job fails."""


class K8STimeoutExceeded(Exception):
    """
    Custom exception to raise when K8S jobs are killed due to timeout.
    """


@register_executor("k8s")
class K8SExecutor(Executor):
    """Implementation of K8SExecutor.
    This class adapts redun jobs to the k8s API.  It uses k8s jobs
    https://kubernetes.io/docs/concepts/workloads/controllers/job/ to
    encapsulate the submissions. For workflows with many tasks, it groups
    multiple tasks into a single k8s job
    (https://kubernetes.io/docs/tasks/job/indexed-parallel-processing-static/).
    to avoid overloading the k8s scheduler.
    and it lacks a debug mode (use minikube or another k8s tool for debug).

    Here are the details of the implementation:
    - The implementation is very similar to AWSBatchExecutor, with some minor
    differences to adapt to the k8s API.  The primary difference is that array
    jobs are handled differently
    - There is no debug mode; if you want to debug K8SExecutor-based workflows,
    use minikube https://minikube.sigs.k8s.io/ to test your workflows locally.
    Minikube is powerful enough to run many workflows on a single local machine.
    - K8SExecutor submits redun tasks (shell scripts and code) as K8S Jobs which
    execute the tasks in K8S Pods (containers).  K8S Jobs wrap pods with
    additional functionality, such as retry and parallel processing.
    - Like the AWSBatchExecutor, this implementation can batch up multiple tasks
    into a single Job.  This is more efficient for the k8s scheduler, if you are
    running more than about 100 tasks.
    - There are a few situations where this implementation can fail to return
    useful log messages from k8s jobs and pods.
    """

    def __init__(self, name: str, scheduler: Optional[Scheduler] = None, config=None):
        super().__init__(name, scheduler=scheduler)
        if config is None:
            raise ValueError("K8SExecutor requires config.")

        # Required config.
        self.image = config["image"]
        self.namespace = config.get("namespace", "default")
        self.scratch_prefix = config["scratch"]
        self.executor_type = config["type"]

        # Optional config.
        self.code_package = parse_code_package_config(config)
        self.secret_name: Optional[str] = config.get("secret_name")
        self.use_import_aws_secrets: bool = config.getboolean("import_aws_secrets", fallback=True)
        self.secret_env_vars = config.get("secret_env_vars", fallback="").strip().split()
        self.create_namespace: bool = config.getboolean("create_namespace", fallback=True)

        self.code_file: Optional[File] = None

        # Default task options.
        self.default_task_options = {
            "vcpus": config.getint("vcpus", 1),
            "memory": config.getfloat("memory", 4),
            "retries": config.getint("retries", 0),
            "ttl_seconds_after_finished": config.getint(
                "ttl_seconds_after_finished",
                k8s_utils.DEFAULT_TTL_SECONDS_AFTER_FINISHED,
            ),
            "service_account_name": config.get("service_account_name", "default"),
            "job_name_prefix": config.get("job_name_prefix", k8s_utils.DEFAULT_JOB_PREFIX),
        }
        if config.get("timeout"):
            self.default_task_options["timeout"] = config.getint("timeout")
        # Add ephemeral_storage to default options if specified in config.
        if config.get("ephemeral_storage"):
            self.default_task_options["ephemeral_storage"] = config.get("ephemeral_storage")
        if config.get("runtime_class_name"):
            self.default_task_options["runtime_class_name"] = config.get("runtime_class_name")
        if config.get("annotations"):
            self.default_task_options["annotations"] = json.loads(config.get("annotations"))
        if config.get("k8s_labels"):
            self.default_task_options["k8s_labels"] = json.loads(config.get("k8s_labels"))
        if config.get("node_affinity"):
            self.default_task_options["node_affinity"] = json.loads(config.get("node_affinity"))
        if config.get("env"):
            self.default_task_options["env"] = json.loads(config.get("env"))
        self.use_default_k8s_labels = config.getboolean("default_k8s_labels", True)

        self.is_running = False
        self._k8s_client = k8s_utils.K8SClient()
        # We use an OrderedDict in order to retain submission order.
        self.pending_k8s_jobs: dict[str, Job | dict[int, Job]] = OrderedDict()
        self.preexisting_k8s_jobs: dict[
            str,
            str | tuple[str, str, int, str],
        ] = {}  # Job hash -> Job ID

        self.interval = config.getfloat("job_monitor_interval", 5.0)

        # Shared per-monitor-cycle budget for transient pod-log fetch
        # retries. A cold/bad kubelet on a node makes log fetches for every
        # pod scheduled there either fail outright or become flaky (each
        # retries a few times before recovering). Rather than letting every
        # pod pay its own full per-pod retry budget, all pods processed in a
        # cycle share this pool of retry-backoff seconds, so the *aggregate*
        # retry time paid this cycle is bounded regardless of whether the
        # node fails pods outright or just slows them down. Constructed
        # fresh at the start of every monitor cycle.
        self._log_fetch_budget: Optional[LogFetchRetryBudget] = None

        min_array_size = config.getint("min_array_size", 5)
        max_array_size = config.getint("max_array_size", 1000)

        major, minor = self._k8s_client.version()
        if major == 1 and minor < 21:
            # Versions prior to 1.21 didn't support indexed jobs
            # (https://kubernetes.io/docs/tasks/job/indexed-parallel-processing-static/)
            logger.warning(
                "kubernetes server version is too old for indexed k8s jobs, "
                "defaulting to individual redun jobs",
            )
            min_array_size = 0
            max_array_size = 0

        self.arrayer = JobArrayer(
            self._submit_jobs,
            self._on_error,
            submit_interval=self.interval,
            stale_time=config.getfloat("job_stale_time", 3.0),
            min_array_size=min_array_size,
            max_array_size=max_array_size,
        )

    def _submit_jobs(self, jobs: list[Job]) -> None:
        """
        Callback for JobArrayer to return arrays of Jobs.
        """
        if len(jobs) == 1:
            # Singleton jobs are given as single element lists.
            self._submit_single_job(jobs[0])
        else:
            self._submit_array_job(jobs)

    def _on_error(self, error: Exception) -> None:
        """
        Callback for JobArrayer to report scheduler-level errors.
        """
        assert self._scheduler
        self._scheduler.reject_job(None, error)

    def gather_inflight_jobs(self) -> None:
        """Collect existing k8s jobs and match them up to redun jobs"""
        running_arrays: dict[str, list[tuple[str, str, int]]] = defaultdict(list)

        jobs = self.get_jobs()

        # Get all running jobs by name.
        for job in jobs:
            # Only reunite with jobs that are still in flight. A terminal-FAILED
            # Job can linger in the cluster until its TTL garbage-collects it;
            # reuniting with it would re-serve that stale failure and immediately
            # reject the redun job instead of re-running it. Skip failed Jobs so
            # they are resubmitted, matching the aws_batch executor, which only
            # gathers inflight jobs. Terminal-SUCCEEDED Jobs are still gathered so
            # a restarted scheduler can recover their result by reuniting rather
            # than recomputing.
            if job.status is not None and self._get_k8s_job_terminal_status(job)[0] == FAILED:
                continue
            job_name = job.metadata.name
            if not is_array_job_name(job_name):
                job_hash = get_hash_from_job_name(job_name)
                if job_hash:
                    self.preexisting_k8s_jobs[job_hash] = job.metadata.uid
                continue

            # Get all child pods of running array jobs for reuniting.
            child_pods = get_k8s_job_pods(self._k8s_client.core, job.metadata.name)
            running_arrays[job_name].extend(
                (
                    child_pod.metadata.name,
                    child_pod.metadata.uid,
                    int(
                        child_pod.metadata.annotations["batch.kubernetes.io/job-completion-index"],
                    ),
                )
                for child_pod in child_pods
            )

        # Match up running array jobs with consistent redun job naming scheme.
        for array_name, child_pod_indices in running_arrays.items():
            # Get path to array file directory on S3 from array job name.
            parent_hash = get_hash_from_job_name(array_name)
            if not parent_hash:
                continue
            eval_file = File(
                get_array_scratch_file(
                    self.scratch_prefix,
                    parent_hash,
                    SCRATCH_HASHES,
                ),
            )
            if not eval_file.exists():
                # Eval file does not exist, so we cannot reunite with this array
                # job.
                continue

            # Get eval_hash for all jobs that were part of the array
            eval_hashes = cast("str", eval_file.read("r")).splitlines()

            # Now match up indices to eval hashes to populate pending jobs by
            # name.
            for (
                child_job_name,
                child_job_id,
                child_job_index,
            ) in child_pod_indices:
                job_hash = eval_hashes[child_job_index]
                self.preexisting_k8s_jobs[job_hash] = (
                    child_job_id,
                    child_job_name,
                    child_job_index,
                    parent_hash,
                )

    def _setup_secrets(self) -> None:
        """
        Setup secrets for k8s jobs.
        """
        if not self.secret_name:
            # If secret name is not given, do not setup secrets.
            return

        # Determine env vars to import through a k8s secret.
        env_vars = {}

        # Import AWS secrets.
        if self.use_import_aws_secrets:
            env_vars.update(aws_utils.get_aws_env_vars())

        # Import local env vars into secret.
        for env_var in self.secret_env_vars:
            value = os.environ.get(env_var)
            if value:
                env_vars[env_var] = value

        k8s_utils.create_k8s_secret(self._k8s_client, self.secret_name, self.namespace, env_vars)

    def _start(self) -> None:
        """
        Start monitoring thread.
        """
        if self.is_running:
            return

        self.is_running = True

        # Ensure k8s namespace exists.
        if self.create_namespace:
            k8s_utils.create_namespace(self._k8s_client, self.namespace)

        self._setup_secrets()

        self._thread = threading.Thread(target=self._monitor, daemon=False)
        self._thread.start()

    def stop(self) -> None:
        """
        Stop Executor and monitoring thread.
        """
        self.arrayer.stop()
        self.is_running = False

    def _monitor(self) -> None:
        """
        Thread for monitoring running K8S jobs.
        """
        assert self._scheduler

        try:
            while self.is_running and (self.pending_k8s_jobs or self.arrayer.num_pending):
                self.log(
                    f"Preparing {self.arrayer.num_pending} job(s) for Job Arrays.",
                    level=logging.DEBUG,
                )
                self.log(
                    f"Waiting on {len(self.pending_k8s_jobs)} K8S job(s): "
                    + " ".join(sorted(self.pending_k8s_jobs.keys())),
                    level=logging.DEBUG,
                )

                # Copy pending_k8s_jobs.keys() since it can change due to new
                # submissions.
                pending_jobs = list(self.pending_k8s_jobs.keys())
                jobs = k8s_describe_jobs(self._k8s_client, pending_jobs, self.namespace)
                # Construct a fresh shared log-fetch retry budget each cycle
                # so a bad node detected in a prior cycle doesn't suppress
                # retries forever.
                self._log_fetch_budget = LogFetchRetryBudget()
                # changing this (IE, removing iter_k8s_job_status) breaks
                # inflight test jobs =
                for job in jobs:
                    self._process_k8s_job_status(job)
                time.sleep(self.interval)

        except Exception as error:
            # Since we run this is method at the top-level of a thread, we need
            # to catch all exceptions so we can properly report them to the
            # scheduler.
            self.log("_monitor got exception", level=logging.INFO)
            self._scheduler.reject_job(None, error)

        self.log("Shutting down executor...", level=logging.DEBUG)
        self.stop()

    def _get_k8s_job_terminal_status(self, job: V1Job) -> tuple[Optional[str], Optional[str]]:
        """
        Determine terminal status from the K8s Job object's status fields.
        Returns (job_status, status_reason) or (None, None) if not yet terminal.

        For singleton jobs (parallelism == 1), ``succeeded > 0`` means the one
        job finished.  For array jobs (parallelism > 1), the counters are
        running totals across all indices, so we must check conditions instead:

        Singleton:
            succeeded > 0           → SUCCEEDED
            conditions type=Failed  → FAILED  (e.g. deadline exceeded, backoff limit)
            failed > 0              → FAILED

        Array (parallelism > 1):
            conditions type=Complete → SUCCEEDED (all completions done)
            conditions type=Failed   → FAILED   (backoff limit / deadline)
            otherwise                → still running

        In the array case, ``job.status.completed_indexes`` tells us which
        specific indices succeeded, and is used by the caller to resolve
        individual redun jobs.
        """
        is_array = job.spec.parallelism is not None and job.spec.parallelism > 1

        if is_array:
            # For array jobs, only job-level conditions indicate a true terminal state.
            # succeeded/failed are running counters and do NOT mean the Job is done.
            if job.status.conditions is not None:
                for condition in job.status.conditions:
                    if condition.type == "Complete" and condition.status == "True":
                        return SUCCEEDED, None
                    if condition.type == "Failed" and condition.status == "True":
                        status_reason = condition.message or "Job failed."
                        return FAILED, f"Error: {status_reason}"
            return None, None

        # Singleton job.
        if job.status.succeeded is not None and job.status.succeeded > 0:
            return SUCCEEDED, None

        # Check conditions first — covers both explicit failures and edge cases
        # like deadline exceeded where failed counter may not be set.
        if job.status.conditions:
            for condition in job.status.conditions:
                if condition.type == "Failed" and condition.status == "True":
                    status_reason = condition.message or condition.reason or "Job failed."
                    return FAILED, f"Error: {status_reason}"

        if job.status.failed is not None and job.status.failed > 0:
            return FAILED, "Error: Job failed."

        return None, None

    def _process_redun_job(
        self,
        job: Job,
        pod: Optional[V1Pod],
        job_status: str,
        status_reason: Optional[str],
        k8s_labels: Optional[list[tuple[str, str]]] = None,
    ) -> None:
        """
        Complete a redun job (done or reject).
        """
        if k8s_labels is None:
            k8s_labels = []

        assert self._scheduler

        if job_status == SUCCEEDED:
            # Assume a recently completed job has valid results.
            result, exists = parse_job_result(self.scratch_prefix, job)
            if exists:
                self._scheduler.done_job(job, result, job_tags=k8s_labels)
            else:
                # This can happen if job ended in an inconsistent state.
                self._scheduler.reject_job(
                    job,
                    FileNotFoundError(
                        get_job_scratch_file(
                            self.scratch_prefix,
                            job,
                            SCRATCH_OUTPUT,
                        ),
                    ),
                    job_tags=k8s_labels,
                )

        elif job_status == FAILED:
            error, error_traceback = parse_job_error(self.scratch_prefix, job)
            logs: list[str] = []

            if pod:
                logs.append(f"*** Logs for K8S pod {pod.metadata.name}: \n")

                # TODO: Consider displaying events in the logs since this can have
                # helpful info as well.
                # core_api = k8s_utils.get_k8s_core_client()
                # events = core_api.list_namespaced_event(
                #     pod.metadata.namespace,
                #     field_selector=f"involvedObject.name={pod.metadata.name}"
                # )

                try:
                    logs.extend(
                        parse_pod_logs(
                            self._k8s_client,
                            pod,
                            budget=self._log_fetch_budget,
                        )
                    )
                except Exception as e:
                    logs.append(f"Failed to parse task logs for redun job {job.id}: {e}")

            # Job failed here, but without an exit code
            # Detect deadline exceeded here and raise exception.
            if status_reason:
                logs.append(f"statusReason: {status_reason}\n")

            error_traceback.logs = logs
            self._scheduler.reject_job(
                job,
                error,
                error_traceback=error_traceback,
                job_tags=k8s_labels,
            )

        else:
            raise AssertionError(f"Unexpected job_status: {job_status}")

    def _process_k8s_job_status(self, job: kubernetes.client.V1Job) -> None:
        """
        Process K8S job statuses.

        Notes:
        ------
        The logic of this function branches on the concept of singleton vs arrayed k8s jobs.
        Singleton jobs have a 1:1 relationship with redun jobs, array jobs have a 1:many
        relationship. Status reporting for k8s jobs means different things depending upon
        whether it is singleton (parallelism == 1) or array (parallelism > 1). See
        _get_k8s_job_terminal_status for more.
        """
        job_status, status_reason = self._get_k8s_job_terminal_status(job)
        if not job_status:
            # Job not yet terminal. Check again next polling cycle.
            return

        # Job has reached a terminal state. Fetch pods for log retrieval only.
        # Sort by creation_timestamp descending so the most recent pod (with the
        # most relevant logs) comes first for singleton jobs.
        pods = sorted(
            get_k8s_job_pods(self._k8s_client.core, job.metadata.name),
            key=lambda p: p.metadata.creation_timestamp
            or datetime.min.replace(tzinfo=timezone.utc),
            reverse=True,
        )

        if job.spec.parallelism is None or job.spec.parallelism == 1:
            # Singleton jobs can be processed directly since they have a 1:1 relationship with
            # redun jobs.
            redun_job: Job = cast("Job", self.pending_k8s_jobs.pop(job.metadata.name))
            k8s_labels = [("k8s_job", job.metadata.uid)]

            self._process_redun_job(
                redun_job,
                pods[0] if pods else None,
                job_status,
                status_reason,
                k8s_labels,
            )

        else:
            # Otherwise, job represents a redun job array, and termination requires management
            # both of the indexing in the job array, as well as processing the k8s job.
            redun_jobs = cast("dict[int, Job]", self.pending_k8s_jobs[job.metadata.name])

            # Build a pod index map for log retrieval.
            pods_by_index: dict[int, V1Pod] = {}
            for p in pods:
                annotations = p.metadata.annotations or {}
                idx_str = annotations.get("batch.kubernetes.io/job-completion-index")
                if idx_str is not None:
                    pods_by_index[int(idx_str)] = p

            # Resolve completed indices from the Job object's completed_indexes field.
            completed_indexes_from_this_job = _parse_completed_indexes(
                job.status.completed_indexes
            )
            for index in list(completed_indexes_from_this_job):
                redun_job2 = redun_jobs.pop(index, None)
                if redun_job2:
                    k8s_labels = [("k8s_job", job.metadata.uid)]
                    self._process_redun_job(
                        redun_job2,
                        pods_by_index.get(index),
                        SUCCEEDED,
                        None,
                        k8s_labels,
                    )

            # Resolve any remaining indices not covered by completed_indexes.
            if redun_jobs:
                if job_status == SUCCEEDED:
                    self.log(
                        f"K8s job {job.metadata.name} reports SUCCEEDED but indices "
                        f"{list(redun_jobs.keys())} were not in completed_indexes. "
                        f"Resolving via scratch output.",
                        level=logging.WARNING,
                    )
                for index in list(redun_jobs.keys()):
                    redun_job2 = redun_jobs.pop(index)
                    k8s_labels = [("k8s_job", job.metadata.uid)]
                    if job_status == SUCCEEDED:
                        # Treat as SUCCEEDED here; _process_redun_job will
                        # attempt to read scratch output and reject with
                        # FileNotFoundError if the result file is missing.
                        orphan_status = SUCCEEDED
                        orphan_reason = None
                    else:
                        orphan_status = job_status
                        orphan_reason = status_reason
                    self._process_redun_job(
                        redun_job2,
                        pods_by_index.get(index),
                        orphan_status,
                        orphan_reason,
                        k8s_labels,
                    )
            self.pending_k8s_jobs.pop(job.metadata.name, None)

    def _get_job_options(self, job: Job) -> dict:
        """
        Determine the task options for a job.

        Task options can be specified at the job-level have precedence over the
        executor-level (within `redun.ini`):
        """
        assert job.task

        job_options = job.get_options()

        task_options = {
            **self.default_task_options,
            **job_options,
        }

        # Add default k8s labels to the job.
        if self.use_default_k8s_labels:
            execution = job.execution
            project = (
                execution.job.task.namespace
                if execution and execution.job and execution.job.task
                else ""
            )
            # Labels must be <= 63 characters, so only include short values
            default_labels = {
                "redun.insitro.com/job_id": job.id,
                "redun.insitro.com/job_hash": job.eval_hash,
                "redun.insitro.com/execution_id": execution.id if execution else "",
                "redun.insitro.com/executor_name": self.name,
                "redun.insitro.com/executor_type": self.executor_type,
            }
            # Annotations have no length limit, so put potentially long values here
            default_annotations = {
                "redun.insitro.com/task_name": job.task.fullname,
                "redun.insitro.com/project": project,
            }
        else:
            default_labels = {}
            default_annotations = {}

        # Merge k8s_labels if needed.
        k8s_labels = {
            **self.default_task_options.get("k8s_labels", {}),
            **default_labels,
            **job_options.get("k8s_labels", {}),
        }
        if k8s_labels:
            task_options["k8s_labels"] = k8s_labels

        # Merge annotations if needed.
        annotations = {
            **self.default_task_options.get("annotations", {}),
            **default_annotations,
            **job_options.get("annotations", {}),
        }
        if annotations:
            task_options["annotations"] = annotations

        # Merge env if needed.
        config_env = self.default_task_options.get("env", {})
        task_env = job_options.get("env", {})
        if config_env or task_env:
            # Task-level env vars override config-level by name.
            task_options["env"] = {**config_env, **task_env}

        return task_options

    def _submit(self, job: Job) -> None:
        """
        Submit Job to executor.
        """
        assert self._scheduler
        assert job.args
        args, kargs = job.args

        # If this is the first submission gather inflight jobs. We also check
        # is_running here as a way of determining whether this is the first
        # submission or not. If we are already running, then we know we have
        # already had jobs submitted and done the inflight check so no reason to
        # do that again here.
        if not self.is_running:
            # Precompute existing inflight jobs for job reuniting.
            self.gather_inflight_jobs()
        # Package code if necessary and we have not already done so. If
        # code_package is False, then we can skip this step. Additionally, if we
        # have already packaged and set code_file, then we do not need to
        # repackage.
        if self.code_package is not False and self.code_file is None:
            code_package = self.code_package or {}
            assert isinstance(code_package, dict)
            self.code_file = package_code(self.scratch_prefix, code_package)

        job_dir = get_job_scratch_dir(self.scratch_prefix, job)
        job_type = "K8S job"

        # Determine job options.
        task_options = self._get_job_options(job)
        cache_scope = CacheScope(task_options.get("cache_scope", CacheScope.BACKEND))

        # Determine if we can reunite with a previous K8S output or job.
        k8s_job_id: Optional[str | tuple[str, str, int, str]] = None
        if cache_scope == CacheScope.BACKEND and job.eval_hash in self.preexisting_k8s_jobs:
            k8s_job_id = self.preexisting_k8s_jobs.pop(job.eval_hash)

            # Handle both single and array jobs.
            if isinstance(k8s_job_id, str):
                # Single job case Make sure k8s API still has a status on this
                # job.
                job_name = task_options["job_name_prefix"] + "-" + job.eval_hash
                existing_jobs = k8s_describe_jobs(
                    self._k8s_client,
                    [job_name],
                    namespace=self.namespace,
                )
                existing_job = existing_jobs[0]  # should be index
                # Reunite with inflight k8s job, if present.
                if existing_job:
                    k8s_job_id = existing_job.metadata.uid
                    self.log(
                        f"reunite redun job {job.id} with {job_type} {k8s_job_id}:\n"
                        f"  scratch_path = {job_dir}",
                    )
                    assert k8s_job_id
                    self.pending_k8s_jobs[job_name] = job
                else:
                    k8s_job_id = None

            elif isinstance(k8s_job_id, tuple):
                # Array job case
                _, _, child_job_index, parent_hash = k8s_job_id
                job_name = f"{task_options['job_name_prefix']}-{parent_hash}-array"
                existing_jobs = k8s_describe_jobs(
                    self._k8s_client,
                    [job_name],
                    namespace=self.namespace,
                )
                # Reunite with inflight k8s job, if present.
                if existing_jobs:
                    existing_job = existing_jobs[0]
                    k8s_job_id = existing_job.metadata.uid
                    self.log(
                        f"reunite redun job {job.id} with {job_type} {k8s_job_id}:\n"
                        f"  scratch_path = {job_dir}",
                    )
                    assert k8s_job_id
                    if job_name not in self.pending_k8s_jobs:
                        self.pending_k8s_jobs[job_name] = cast("dict[int, Job]", {})
                    cast("dict[int, Job]", self.pending_k8s_jobs[job_name])[child_job_index] = job
                else:
                    k8s_job_id = None
            else:
                raise AssertionError(f"Unknown k8s_job_id type: {type(k8s_job_id)}")

        # Job arrayer will handle actual submission after bunching to an array
        # job, if necessary.
        if k8s_job_id is None:
            self.arrayer.add_job(job)

        self._start()

    def _submit_array_job(self, jobs: list[Job]) -> str:
        """Submits an array job, returning job name uuid"""
        array_size = len(jobs)

        # Generate a unique name for job with no '-' to simplify job name
        # parsing.
        array_uuid = uuid.uuid4().hex

        # Write all scratch files for array job.
        write_array_job_scratch_files(
            jobs,
            self.scratch_prefix,
            array_uuid,
            include_eval_hash=True,
        )

        # All jobs identical so just grab the first one
        job = jobs[0]
        assert job.task
        if job.task.script:
            raise NotImplementedError("Array jobs not supported for scripts")

        task_options = self._get_job_options(job)
        image = task_options.pop("image", self.image)
        namespace = task_options.pop("namespace", self.namespace)

        job_type = "K8S job"

        k8s_resp = submit_task(
            self._k8s_client,
            image,
            namespace,
            self.scratch_prefix,
            job,
            job.task,
            job_options=task_options,
            code_file=self.code_file,
            array_uuid=array_uuid,
            array_size=array_size,
            secret_name=self.secret_name,
        )

        # Add entire array to array jobs, and all jobs in array to pending jobs.
        array_job_name = k8s_resp.metadata.name
        self.pending_k8s_jobs[array_job_name] = {}
        for i in range(array_size):
            cast("dict[int, Job]", self.pending_k8s_jobs[array_job_name])[i] = jobs[i]
        array_job_id = k8s_resp.metadata.uid

        self.log(
            "submit {array_size} redun job(s) as {job_type} {k8s_job_id}:\n"
            "  array_job_id   = {array_job_id}\n"
            "  array_job_name = {job_name}\n"
            "  array_size     = {array_size}\n"
            "  scratch_path   = {job_dir}".format(
                array_job_id=array_job_id,
                job_type=job_type,
                array_size=array_size,
                k8s_job_id=array_job_id,
                job_dir=get_array_scratch_file(self.scratch_prefix, array_uuid, ""),
                job_name=array_job_name,
            ),
        )
        return array_uuid

    def _submit_single_job(self, job: Job) -> None:
        """
        Actually submits a job.  Caching detects if it should be part of an array job.
        """
        assert job.args
        args, kwargs = job.args
        task_options = self._get_job_options(job)
        image = task_options.pop("image", self.image)
        namespace = task_options.pop("namespace", self.namespace)

        job_dir = get_job_scratch_dir(self.scratch_prefix, job)
        job_type = "K8S job"

        # Submit a new Batch job.
        if not job.task.script:
            k8s_resp = submit_task(
                self._k8s_client,
                image,
                namespace,
                self.scratch_prefix,
                job,
                job.task,
                args=args,
                kwargs=kwargs,
                job_options=task_options,
                code_file=self.code_file,
                secret_name=self.secret_name,
            )
        else:
            command = get_task_command(job.task, args, kwargs)
            k8s_resp = submit_command(
                self._k8s_client,
                image,
                namespace,
                self.scratch_prefix,
                job,
                command,
                job_options=task_options,
                secret_name=self.secret_name,
            )

        k8s_job_id = k8s_resp.metadata.uid
        job_name = k8s_resp.metadata.name
        self.log(
            f"submit redun job {job.id} as {job_type} {k8s_job_id}:\n"
            f"  job_id       = {k8s_job_id}\n"
            f"  job_name     = {job_name}\n"
            f"  scratch_path = {job_dir}",
        )
        self.pending_k8s_jobs[job_name] = job

    def submit(self, job: Job) -> None:
        """
        Submit Job to executor.
        """
        return self._submit(job)

    def submit_script(self, job: Job) -> None:
        """
        Submit Job for script task to executor.
        """
        return self._submit(job)

    def get_jobs(self) -> Iterator[V1Job]:
        """
        Iterates active k8s jobs.
        """
        return k8s_list_jobs(self._k8s_client)
