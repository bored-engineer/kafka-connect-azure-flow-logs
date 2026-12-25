Flow logs written by Azure in December 2026, for test traffic between VMs that were created for it.

- `vnet-v4.json`: a client that connects to a private endpoint. The flow log was created with version 2, which Azure writes as `flowLogVersion` 4.
- `vnet-v5.json`: a server behind that endpoint's Private Link service. The flow log was created with version 5.

Most flow tuples were removed. Resource GUIDs, MAC addresses, private link IDs and public IP addresses were replaced. Everything else, including the formatting, is as Azure wrote it. There are none for NSG flow logs, as Azure no longer lets new ones be created.
