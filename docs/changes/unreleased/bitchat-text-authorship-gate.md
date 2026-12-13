# Bitchat: public text with a failed authorship check is not bridged

The Bitchat adapter's text eligibility gate relayed every public text with
text and a well-formed native key, including a text whose backend reported
`verified: false` — the backend's authorship check ran and failed for the
sender. Such a text was published to the other transport labelled
"unverified".

The gate now refuses text whose authorship check explicitly failed, under a
new `authorship_failed` reason, counted as `authorship_failures_ignored` in
the adapter diagnostics, and before the native key is reserved for
deduplication: the same key arriving later with a passed check is still
admitted. Text the backend could not check (`verified` absent, no verified
peer key for the sender) keeps the existing behavior and is bridged with the
unknown verification evidence presented by attribution. A record whose
`verified` field carries another JSON type never reaches the gate: the parser
refuses it as a malformed record and the transport counts it as a protocol
error. Public files keep requiring a passed check.

Own echo, gossip provenance, and the file rules keep their evaluation order.
