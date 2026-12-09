class PipelineError(Exception):
    """Raised by stage handlers when their try/except packaged the failure.

    Distinguishes Code failures (handler ran) from Runtime failures
    (Lambda runtime killed the process before any handler code) in the
    failure_handling Lambda's classification step. See ADR 0003.
    """


class UpstreamUnavailable(PipelineError):
    """A PipelineError whose cause is a connection failure or timeout to the data host.

    The adapter's retries all run in one Lambda container, so a container that
    cannot reach the host fails every attempt. The state machine retries this
    error by name, as a new invocation that can land on another container.
    """
