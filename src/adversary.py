"""Adversary node: behaves maliciously for Paxos and PBFT to test protocol resilience."""

import os
import asyncio
import random
import json
import node as node_module


class Adversary(node_module.Node):
    async def handle_pbft_prepare(self, request):
        # Occasionally suppress prepares, sometimes equivocate signer id
        body = await request.json()
        seq = body.get('sequence')
        if random.random() < 0.3:
            # drop the prepare (simulate omission)
            return node_module.web.json_response({'ok': False})
        signer = self.node_id if random.random() < 0.6 else (self.node_id + 100)
        self.prepares.setdefault(seq, set()).add(signer)
        return node_module.web.json_response({'ok': True})

    async def handle_paxos_prepare(self, request):
        # Sometimes promise, sometimes ignore, sometimes promise with conflicting accepted
        body = await request.json()
        pid = body.get('proposal_id')
        tx = body.get('tx')
        if random.random() < 0.25:
            return node_module.web.json_response({'promise': False})
        # sometimes claim previously accepted a different value
        if random.random() < 0.2:
            fake = (pid - 1, tx + '-fake')
            return node_module.web.json_response({'promise': True, 'accepted': fake})
        # behave normally
        return await super().handle_paxos_prepare(request)

    async def handle_paxos_accept(self, request):
        body = await request.json()
        # randomly accept but persist wrong data or drop
        if random.random() < 0.2:
            return node_module.web.json_response({'accepted': False})
        if random.random() < 0.15:
            # accept but write a conflicting tx to disk
            pid = body.get('proposal_id')
            tx = body.get('tx') + '-corrupt'
            self.accepted = (pid, tx)
            try:
                with open(self.accepted_file, 'w') as f:
                    json.dump({'proposal_id': pid, 'tx': tx}, f)
            except Exception:
                pass
            return node_module.web.json_response({'accepted': True})
        return await super().handle_paxos_accept(request)


if __name__ == '__main__':
    os.environ['ADV'] = '1'
    a = Adversary()
    asyncio.run(a.start())
