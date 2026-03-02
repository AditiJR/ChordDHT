# config.py

# --- CHORD RING CONFIGURATION ---
M_BITS = 16
ID_SPACE = 2 ** M_BITS

# --- REPLICATION & CONSISTENCY ---
# Total replicas to store (Owner + N-1 Successors)
REPLICATION_FACTOR = 3

# Quorum Parameters (Strong Consistency / CP-leaning)
# Constraint: W + R > REPLICATION_FACTOR is recommended for overlaps.
# For Read-One, Write-All (ROWA), you would set W=3, R=1.
# For Quorums, you might set W=2, R=2.
W = 2
R = 2

# --- SECURITY ---
# Shared secret for HMAC Authentication.
# All nodes must have this same key to talk to each other.
SECRET_KEY = b"distributed-systems-final-project-secret-2025"