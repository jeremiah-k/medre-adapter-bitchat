"""Ingress gate for backend ``message`` events.

The design handoff for this adapter names the forwarding rules the
adapter owns (the Witchat router keeps its own policy underneath):

1. **Gossip-provenance messages are not forwarded by default.** A
   ``message`` whose ``provenance`` is ``gossip`` (the packet or any
   reassembled fragment carried the backend's replay marker) is history
   replay, not live mesh traffic; the default keeps gossip history out of
   live forwarding. A configuration flag may enable it later; none is
   built now.
2. **The node's own echoes are suppressed.** The backend echoes the
   node's own public sends back through the mesh; an event whose sender
   peer id equals the node identity reported on ``hello`` never enters
   the MEDRE pipeline, so a send cannot create an inbound event that a
   route would relay back out.
3. **A failed authorship check refuses text.** A text ``message`` whose
   ``verified`` is ``False`` carries the backend's explicit report that
   its authorship check ran and failed for the sender; such an event is
   ignored under its own reason and never reaches dedup or admission.
   Files already require a passed check.
4. **Only public text relays.** The headless interface emits public text
   only, and an empty body is not a text event.

The per-event order is: own echo, gossip, the file rules (files require
a passed check, nonempty bytes, and a well-formed key), then for text
the authorship check, the empty-body check, and the key-shape check.

The classifier is pure and content-free in its reasons: classification
never inspects message bodies for policy beyond the empty-body check and
never logs them.
"""

from __future__ import annotations

from dataclasses import dataclass

from medre.adapters.bitchat.identity import file_key_matches, message_key_matches
from medre.adapters.bitchat.protocol import PROVENANCE_GOSSIP, FileEvent, MessageEvent

__all__ = [
    "REASON_AUTHORSHIP_FAILED",
    "REASON_EMPTY_TEXT",
    "REASON_GOSSIP",
    "REASON_MALFORMED",
    "REASON_OWN_ECHO",
    "REASON_RELAY",
    "ClassificationResult",
    "BitchatMessageGate",
]

REASON_RELAY = "relay"
REASON_GOSSIP = "gossip_not_forwarded"
REASON_OWN_ECHO = "own_echo"
REASON_AUTHORSHIP_FAILED = "authorship_failed"
REASON_EMPTY_TEXT = "empty_text"
REASON_MALFORMED = "malformed_key"


@dataclass(frozen=True, slots=True)
class ClassificationResult:
    """One message gate decision.

    Attributes
    ----------
    action:
        ``"relay"`` or ``"ignore"``. The headless interface dispatches
        public text only, so the family's ``"drop"`` action has no
        producer here; unparseable frames are refused at the protocol
        boundary before classification.
    reason:
        Machine token: one of the ``REASON_*`` constants.
    """

    action: str
    reason: str


class BitchatMessageGate:
    """Classify one backend message event against the forwarding rules.

    Parameters
    ----------
    own_peer_id:
        The node identity reported on ``hello``, or ``None`` before the
        hello line arrived. A ``None`` identity suppresses nothing: the
        echo check simply cannot match yet.
    """

    def __init__(self, own_peer_id: str | None = None) -> None:
        self._own_peer_id = own_peer_id

    @property
    def own_peer_id(self) -> str | None:
        """The current node identity used for echo suppression."""
        return self._own_peer_id

    def set_own_peer_id(self, peer_id: str | None) -> None:
        """Record the node identity reported on ``hello``."""
        self._own_peer_id = peer_id

    def classify(self, event: MessageEvent | FileEvent) -> ClassificationResult:
        """Return the gate decision for one backend message event.

        A text event with ``verified is None`` (the backend had no
        verified peer key for the sender) relays: the attribution layer
        presents the backend's unknown verification without turning it
        into a trust claim.
        """
        if self._own_peer_id is not None and event.peer_id == self._own_peer_id:
            return ClassificationResult(action="ignore", reason=REASON_OWN_ECHO)
        if event.provenance == PROVENANCE_GOSSIP:
            return ClassificationResult(action="ignore", reason=REASON_GOSSIP)
        if isinstance(event, FileEvent):
            if (
                not event.verified
                or not event.data
                or not file_key_matches(event.key, event.peer_id, event.timestamp_ms)
            ):
                return ClassificationResult(action="ignore", reason=REASON_MALFORMED)
            return ClassificationResult(action="relay", reason=REASON_RELAY)
        if event.verified is False:
            return ClassificationResult(
                action="ignore", reason=REASON_AUTHORSHIP_FAILED
            )
        if not event.text:
            return ClassificationResult(action="ignore", reason=REASON_EMPTY_TEXT)
        if not message_key_matches(event.key, event.peer_id, event.timestamp_ms):
            return ClassificationResult(action="ignore", reason=REASON_MALFORMED)
        return ClassificationResult(action="relay", reason=REASON_RELAY)
