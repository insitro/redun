# Utility routines for k8s API interactions
# This library contains standardized routines for interacting with k8s through its API
# It uses the Official Python client library for kubernetes:
# https://github.com/kubernetes-client/python
from base64 import b64encode
from typing import Any, Optional

from kubernetes import client, config
from kubernetes.client.exceptions import ApiException
from kubernetes.config import ConfigException

from redun.logging import logger

DEFAULT_JOB_PREFIX = "redun-job"
DEFAULT_TTL_SECONDS_AFTER_FINISHED = 4 * 60 * 60


class K8SClient:
    """
    This class manages multiple k8s clients and their config loading.
    """

    def __init__(self) -> None:
        self._is_loaded = False
        self._core: Optional[client.CoreV1Api] = None
        self._custom_objects: Optional[client.CustomObjectsApi] = None
        self._batch: Optional[client.BatchV1Api] = None
        self._rbac: Optional[client.RbacAuthorizationV1Api] = None

    def load_config(self) -> None:
        """
        Loads k8s config if not loaded.
        """
        if not self._is_loaded:
            try:
                config.load_kube_config()
            except ConfigException:
                logger.warning(
                    "config.load_kube_config() failed. "
                    "Resorting to config.load_incluster_config().",
                )
                config.load_incluster_config()
            self._is_loaded = True

    def version(self) -> tuple[int, int]:
        """
        Returns an API client support k8s version API.

        https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/VersionApi.md
        """
        self.load_config()
        version_info = client.VersionApi().get_code()
        major = int(version_info.major.replace("+", ""))
        minor = int(version_info.minor.replace("+", ""))
        return major, minor

    @property
    def core(self) -> client.CoreV1Api:
        """
        Returns an API client support k8s core API.

        https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/CoreV1Api.md
        """
        if not self._core:
            self.load_config()
            self._core = client.CoreV1Api()
        return self._core

    @property
    def custom_objects(self) -> client.CustomObjectsApi:
        """
        Returns an API client support k8s custom_objects API.

        https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/CustomObjectsApi.md
        """
        if not self._custom_objects:
            self.load_config()
            self._custom_objects = client.CustomObjectsApi()
        return self._custom_objects

    @property
    def batch(self) -> client.BatchV1Api:
        """
        Returns an API client supporting k8s batch API.

        https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/BatchV1Api.md
        """
        if not self._batch:
            self.load_config()
            self._batch = client.BatchV1Api()
        return self._batch

    @property
    def rbac(self) -> client.RbacAuthorizationV1Api:
        """
        Returns an API client support k8s RbacAuthorizationV1 API.

        https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/RbacAuthorizationV1Api.md
        """
        if not self._rbac:
            self.load_config()
            self._rbac = client.RbacAuthorizationV1Api()
        return self._rbac


def delete_k8s_secret(k8s_client: K8SClient, secret_name: str, namespace: str) -> None:
    """
    Deletes a k8s Secret. If Secret doesn't exist, it does not throw an error.
    """
    try:
        k8s_client.core.delete_namespaced_secret(secret_name, namespace)
    except ApiException as error:
        if error.status != 404:
            # If secret doesn't exist, then this is a no-op.
            raise


def create_k8s_secret(
    k8s_client: K8SClient,
    secret_name: str,
    namespace: str,
    secret_data: dict,
    secret_type: str = "Opaque",
) -> Any:
    """
    Creates a k8s Secret from a dict of key-value pairs.
    """
    # Build secret.
    metadata = {"name": secret_name, "namespace": namespace}
    data = {
        key: b64encode(value.encode("utf8")).decode("utf8") for key, value in secret_data.items()
    }
    body = client.V1Secret("v1", data, False, "Secret", metadata, type=secret_type)

    # Create secret.
    try:
        return k8s_client.core.create_namespaced_secret(namespace, body)
    except ApiException as error:
        if error.status == 409:
            # Secret already exists, just patch it.
            return k8s_client.core.replace_namespaced_secret(secret_name, namespace, body)
        raise


def create_resources(
    requests: Optional[dict] = None,
    limits: Optional[dict] = None,
) -> client.V1ResourceRequirements:
    """
    Creates resource limits for k8s pods.

    https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/V1ResourceRequirements.md
    """
    resources = client.V1ResourceRequirements()
    resources.requests = _stringify_values(requests)
    resources.limits = _stringify_values(limits)

    return resources


def _stringify(value: Any) -> str:
    """Converts a config value to a string, writing bools as JSON does ("true"/"false")."""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def _stringify_values(
    mapping: Optional[dict[str, Any]], keep_none: bool = False
) -> dict[str, Optional[str]]:
    """
    Returns a copy of `mapping` with non-string values converted to strings.

    Newer kubernetes clients validate that label, annotation, env var, and resource quantity
    values are strings, but these mappings can come from JSON config or task options, where
    values may be numbers or bools. `None` values are dropped, or kept as is when `keep_none`
    is set (`None` means "unset" for env vars).
    """
    return {
        key: value if value is None else _stringify(value)
        for key, value in (mapping or {}).items()
        if value is not None or keep_none
    }


def _build_node_affinity(node_affinity: dict[str, Any]) -> client.V1Affinity:
    """
    Builds a V1Affinity object from a node_affinity configuration dict.

    Expected format:
    {
        "required_during_scheduling_ignored_during_execution": [
            {
                "match_expressions": [
                    {
                        "key": "node.kubernetes.io/instance-type",
                        "operator": "In",
                        "values": ["i3.xlarge", "i3.2xlarge"]
                    }
                ]
            }
        ]
    }

    https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/V1Affinity.md
    """
    node_selector_terms = []

    # Build required node selector terms
    if "required_during_scheduling_ignored_during_execution" in node_affinity:
        for term_config in node_affinity["required_during_scheduling_ignored_during_execution"]:
            match_expressions = []
            if "match_expressions" in term_config:
                for expr in term_config["match_expressions"]:
                    match_expressions.append(
                        client.V1NodeSelectorRequirement(
                            key=expr["key"],
                            operator=expr["operator"],
                            values=expr.get("values", []),
                        )
                    )

            if match_expressions:
                node_selector_terms.append(
                    client.V1NodeSelectorTerm(match_expressions=match_expressions)
                )

    if not node_selector_terms:
        raise ValueError(
            "node_affinity must contain at least one required_during_scheduling_ignored_during_execution term with match_expressions"
        )

    return client.V1Affinity(
        node_affinity=client.V1NodeAffinity(
            required_during_scheduling_ignored_during_execution=client.V1NodeSelector(
                node_selector_terms=node_selector_terms
            )
        )
    )


def create_pod_failure_policy() -> client.V1PodFailurePolicy:
    """Get a pod failure policy that doesn't count pod disruptions as failures.

    Kubernetes marks pods it removes for its own reasons with the `DisruptionTarget` condition,
    which covers the following cases:

    - Scheduler preemption (e.g. DaemonSet pods with high priority landing on a nearly full node that
        ends up pushing out an existing pod).
    - API-initiated eviction (e.g. Karpenter consolidation or node drain).
    - NoExecute taints (pods evicted due to node taints).
    - Pod garbage collection.
    - Kubelet node-pressure eviction.

    With this policy the Job controller replaces such pods without counting them towards
    `backoffLimit` (or `status.failed`), so infrastructure churn doesn't fail jobs that have no
    retries. Container failures (non-zero exit codes, OOM kills) are not ignored and fail the Job
    as before. Nothing limits how many disruptions are ignored, so `create_job_object` sets this
    policy only on a Job with `activeDeadlineSeconds` (the task's `timeout`), which bounds the Job
    however many pods it replaces.

    See: https://kubernetes.io/docs/concepts/workloads/controllers/job/#pod-failure-policy
    """
    return client.V1PodFailurePolicy(
        rules=[
            client.V1PodFailurePolicyRule(
                action="Ignore",
                on_pod_conditions=[
                    client.V1PodFailurePolicyOnPodConditionsPattern(
                        type="DisruptionTarget",
                        status="True",
                    ),
                ],
            ),
        ],
    )


def create_job_object(
    name: str = DEFAULT_JOB_PREFIX,
    image: str = "bash",
    command: list[str] = ["false"],
    resources: Optional[client.V1ResourceRequirements] = None,
    timeout: Optional[int] = None,
    labels: Optional[dict[str, Any]] = None,
    uid: Optional[str] = None,
    retries: int = 1,
    service_account_name: Optional[str] = "default",
    annotations: Optional[dict[str, Any]] = None,
    secret_name: Optional[str] = None,
    node_affinity: Optional[dict[str, Any]] = None,
    env: Optional[dict[str, Any]] = None,
    volumes: Optional[list[dict[str, Any]]] = None,
    volume_mounts: Optional[list[dict[str, Any]]] = None,
    ttl_seconds_after_finished: int = DEFAULT_TTL_SECONDS_AFTER_FINISHED,
    runtime_class_name: Optional[str] = None,
) -> client.V1Job:
    """Creates a job object for redun job.
    https://github.com/kubernetes-client/python/blob/master/kubernetes/docs/V1Job.md
    Also creates necessary sub-objects"""
    # Container environment variables.
    container_env = []

    # Forward AWS secrets to the container environment variables.
    aws_env_keys = ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN"]
    if secret_name:
        container_env.extend(
            [
                {
                    "name": key,
                    "valueFrom": {
                        "secretKeyRef": {
                            "name": secret_name,
                            "key": key,
                            "optional": True,
                        },
                    },
                }
                for key in aws_env_keys
            ],
        )

    # Add user-provided environment variables.
    if env:
        container_env.extend(
            [
                client.V1EnvVar(name=name, value=value)
                for name, value in _stringify_values(env, keep_none=True).items()
            ]
        )

    container = client.V1Container(
        name=name,
        image=image,
        args=command,
        env=container_env,
        volume_mounts=volume_mounts or None,
    )

    if resources is None:
        container.resources = create_resources()
    else:
        container.resources = resources

    # Build node affinity if provided
    affinity = None
    if node_affinity:
        affinity = _build_node_affinity(node_affinity)

    pod_spec = client.V1PodSpec(
        service_account_name=service_account_name,
        # pod failure policy set below for a Job with a timeout requires "Never".
        restart_policy="Never",
        image_pull_secrets=[{"name": "regcred"}],
        containers=[container],
        affinity=affinity,
        volumes=volumes or None,
        runtime_class_name=runtime_class_name,
    )

    labels = _stringify_values(labels)
    annotations = _stringify_values(annotations)

    # Create and configurate a pod template spec section
    template = client.V1PodTemplateSpec(
        metadata=client.V1ObjectMeta(annotations=annotations, labels=labels),
        spec=pod_spec,
    )

    # Create the spec of job deployment
    spec = client.V1JobSpec(
        template=template,
        backoff_limit=retries,
        ttl_seconds_after_finished=ttl_seconds_after_finished,
    )
    if timeout:
        spec.active_deadline_seconds = timeout
        spec.pod_failure_policy = create_pod_failure_policy()

    # Instantiate the job object
    return client.V1Job(
        api_version="batch/v1",
        kind="Job",
        metadata=client.V1ObjectMeta(annotations=annotations, name=name, labels=labels, uid=uid),
        spec=spec,
    )


def create_namespace(k8s_client: K8SClient, namespace: str) -> None:
    """Create a k8s namespace"""
    try:
        k8s_client.core.create_namespace(
            client.V1Namespace(metadata=client.V1ObjectMeta(name=namespace)),
        )
    except client.exceptions.ApiException as error:
        if error.status == 409 and error.reason == "Conflict":
            pass
        else:
            logger.error("Unexpected exception creating namespace", error.body)
            raise


def annotate_service_account(
    k8s_client: K8SClient,
    namespace: str,
    sa_name: str,
    annotations_to_append: dict,
) -> None:
    """Annotate a service account with additional annotations

    Args:
        namespace: Namespace wherein service account resides.
        sa_name: Service account name.
        annotations_to_append: Dict of annotations to append.
    """
    sa = k8s_client.core.read_namespaced_service_account(sa_name, namespace)

    existing_annotations = sa.metadata.annotations or {}
    existing_annotations.update(annotations_to_append)
    sa.metadata.annotations = existing_annotations
    try:
        k8s_client.core.replace_namespaced_service_account(sa_name, namespace, sa)
        logger.info(
            f"ServiceAccount: {sa_name} in namespace: {namespace} annotated with "
            f"{existing_annotations}",
        )
    except client.exceptions.ApiException as error:
        logger.error("Unexpected exception annotating SA: ", error.body)
        raise


def delete_namespace(k8s_client: K8SClient, namespace: str) -> None:
    """Delete a k8s namespace"""
    try:
        k8s_client.core.delete_namespace(name=namespace)
    except client.exceptions.ApiException as error:
        logger.error("Unexpected exception deleting namespace", error.body)
        raise


def create_job(k8s_client: K8SClient, job: client.V1Job, namespace: str) -> client.V1Job:
    """
    Creates an actual k8s job.
    """
    try:
        return k8s_client.batch.create_namespaced_job(body=job, namespace=namespace)
    except client.exceptions.ApiException as error:
        if error.status == 409 and error.reason == "Conflict":
            # Job already exsists, return it.
            return k8s_client.batch.read_namespaced_job(job.metadata.name, namespace=namespace)
        logger.error("Error submitting k8s job:", error.body)
        raise


def delete_job(k8s_client: K8SClient, name: str, namespace: str) -> Any:
    """
    Deletes an existing k8s job.
    """
    return k8s_client.batch.delete_namespaced_job(
        name=name,
        namespace=namespace,
        body=client.V1DeleteOptions(propagation_policy="Background"),
    )
