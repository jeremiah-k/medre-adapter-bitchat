# Bitchat: unchanged radio readiness logs at debug

Every periodic `radio_state` report the backend emitted logged at INFO,
so the readiness heartbeats flooded the operator log with lines that
repeated an unchanged value.

The first readiness report of an adapter lifetime and every change in
readiness still log at INFO; unchanged repeats log at DEBUG. A report
from a stale lifetime (an adapter generation that has already been
replaced) neither logs nor refreshes native health.
