# Permission recovery status, sample set v2

This set records requests to Callosum and replies from its local management
surface. Relative to the v1 samples, a started incident with an unresolved hub
now names the missing witnesses from the durable start. It does not report a
previously counted receipt if it can no longer prove the shared-list state
in which that receipt was counted. The v1 samples
remain unchanged.

Run the `recovery_status_vectors_match_production` library test in `fed-runtime`
to check the fixtures. To write a new set, run the test with
`CK_CALLOSUM_WRITE_RECOVERY_STATUS_VECTORS` set to an output directory.
`SHA256SUMS` verifies the exact generated file.
