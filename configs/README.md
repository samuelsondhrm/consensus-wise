# Configuration handoff

`node.example.json` records the frozen defaults for PIC4's configuration loader. It is a template, not a supported server invocation yet. Use unique node identities, ports and data directories; keep `cluster_id` and the initial four-voter configuration identical on every node, joiners included. New members use `"mode": "join"` with that same initial configuration; join only means the node is not an initial voter. Staging deadline and connection limits still need PIC4/PIC1 agreement.
