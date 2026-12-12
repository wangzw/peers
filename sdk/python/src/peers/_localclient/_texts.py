"""The texts the Python SDK's Broker selection and connection produce.

Every text is the one Go's ``localclient`` produces for a calling program; the
Go forms that name an MCP session and server do not apply here.
"""

from ._connection import Kind

NO_BROKER = (
    "no Broker is available for this account; if a system Broker is installed on this host, "
    "ask the administrator to start it. Otherwise start a user Broker with `peers-broker "
    "install`, or run `peers-broker run` in a terminal."
)

BROKER_REFUSED_CONNECTION = (
    "the Broker is running but refused this connection; this account or the whole host may "
    "have reached its connection limit, so retry shortly."
)

LOOP_LOST_TEXT = "the connection to the Broker was lost; reconnecting"

SYSTEM_BROKER_UNAVAILABLE_NON_ROOT = (
    "the system Broker is unavailable; ask the administrator to start it"
)
SYSTEM_BROKER_UNAVAILABLE_ROOT = (
    "the system Broker is unavailable; start it with `peers-broker start`"
)


def unavailable(reason: str) -> str:
    """The sentence for a failed attempt at a user Broker."""
    return f"the Broker is unavailable: {reason}; retrying in the background."


def system_broker_unavailable(is_root: bool) -> str:
    """The sentence for an unavailable system Broker."""
    if is_root:
        return SYSTEM_BROKER_UNAVAILABLE_ROOT
    return SYSTEM_BROKER_UNAVAILABLE_NON_ROOT


def system_broker_unresponsive(reason: str, caller: str) -> str:
    """The sentence for a system Broker whose socket answers but whose call fails."""
    return (
        f"the system Broker is running but is not answering: {reason}; {caller} retries in "
        "the background, and if this persists, ask the administrator to check it."
    )


def system_broker_unreachable(path: str, reason: str, caller: str) -> str:
    """The sentence for a system socket the probe could not reach."""
    return f"cannot reach the system Broker at {path}: {reason}; {caller} retries in the background."


def version_mismatch_detail(broker_version: int, caller: str, version: int) -> str:
    """The detail sentence naming both local protocol versions."""
    if broker_version != 0:
        return (
            f"the running Broker speaks local protocol version {broker_version}; {caller} "
            f"speaks version {version}"
        )
    return (
        f"the running Broker speaks a different local protocol version; {caller} speaks "
        f"version {version}"
    )


def loop_remedy(kind: Kind, caller: str) -> str:
    """What to restart after a version mismatch, by the target's kind."""
    if kind is Kind.SYSTEM:
        return (
            "ask the administrator to restart the Broker system service with the same peers "
            f"version as {caller}; {caller} reconnects by itself"
        )
    return (
        f"restart the Broker of this account with the same peers version as {caller}, either "
        "with `peers-broker install` or by running `peers-broker run` in a terminal; "
        f"{caller} reconnects by itself"
    )


def mismatch_text(kind: Kind, path: str, uid: int, euid: int) -> str:
    """The path-and-uid sentence for a socket answered by the wrong account."""
    if kind is Kind.SYSTEM:
        return f"the system Broker socket {path} is served by uid {uid}, not root"
    return f"the user Broker socket {path} is served by uid {uid}, not this account ({euid})"


def selection_mismatch(kind: Kind, path: str, uid: int, euid: int) -> str:
    """The detail for a socket answered at selection by an account that may not serve it."""
    text = mismatch_text(kind, path, uid, euid)
    if kind is Kind.SYSTEM:
        return f"{text}; {NO_BROKER}"
    return text
