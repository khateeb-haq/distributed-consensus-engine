import os
import asyncio
import json
import aiohttp
from aiohttp import web
import logging
import time
from pathlib import Path
from src.crypto_utils import generate_keypair, serialize_public_key, sign, verify, serialize_private_key, load_public_key
import hashlib

logging.basicConfig(level=logging.INFO)


class Node:
    def __init__(self):
        self.node_id = int(os.environ.get("NODE_ID", "1"))
        peers_env = os.environ.get("PEERS", "")
        self.peers = [p for p in peers_env.split(",") if p]
        self.mode = os.environ.get("MODE", "A")  # A = Paxos, B = PBFT
        self.adv = os.environ.get("ADV", "0") == "1"
        self.port = int(os.environ.get("PORT", 8000 + self.node_id))
        self.leader = None
        self.n = len(self.peers) + 1
        # leader election helpers
        self.last_seen = {}  # peer -> timestamp
        self.leader_last_seen = time.time()
        self.election_in_progress = False
        self.election_timeout = 1

        # Paxos state
        self.promised_id = None
        self.accepted = None

        # persistent accepted state filename
        self.accepted_file = Path(f"accepted_{self.node_id}.json")
        # load accepted if present
        try:
            if self.accepted_file.exists():
                with open(self.accepted_file, 'r') as f:
                    j = json.load(f)
                    self.accepted = (j.get('proposal_id'), j.get('tx'))
        except Exception:
            self.accepted = None

        # PBFT state
        self.view = 0
        self.sequence = 0
        self.preprepares = {}
        self.prepares = {}
        self.commits = {}

        self.ledger_file = Path(f"ledger_{self.node_id}.log")

        # crypto
        self.sk, self.pk = generate_keypair()
        self.peer_keys = {}

    async def start(self):
        app = web.Application()
        app.add_routes([
            web.get('/heartbeat', self.handle_heartbeat),
            web.post('/election', self.handle_election),
            web.post('/coordinator', self.handle_coordinator),
            web.get('/pubkey', self.handle_pubkey),
            web.post('/submit', self.handle_submit),
            web.post('/paxos/prepare', self.handle_paxos_prepare),
            web.post('/paxos/accept', self.handle_paxos_accept),
            web.post('/paxos/learn', self.handle_paxos_learn),
            web.post('/pbft/preprepare', self.handle_pbft_preprepare),
            web.post('/pbft/prepare', self.handle_pbft_prepare),
            web.post('/pbft/commit', self.handle_pbft_commit),
        ])

        runner = web.AppRunner(app)
        await runner.setup()
        site = web.TCPSite(runner, '0.0.0.0', self.port)
        await site.start()

        # fetch peer keys
        await self.fetch_peer_keys()

        asyncio.create_task(self.heartbeat_loop())
        asyncio.create_task(self.leader_monitor_loop())

        logging.info(f"Node {self.node_id} running on port {self.port} mode={self.mode} adv={self.adv}")

        while True:
            await asyncio.sleep(3600)

    async def fetch_peer_keys(self):
        async with aiohttp.ClientSession() as s:
            for p in self.peers:
                try:
                    url = f"http://{p}/pubkey"
                    async with s.get(url, timeout=2) as r:
                        if r.status == 200:
                            pem = await r.read()
                            self.peer_keys[p] = load_public_key(pem)
                except Exception:
                    continue

    async def heartbeat_loop(self):
        # naive bully-style: pick highest alive id as leader
        while True:
            alive = []
            async with aiohttp.ClientSession() as s:
                for p in self.peers:
                    try:
                        async with s.get(f"http://{p}/heartbeat", timeout=1) as r:
                            if r.status == 200:
                                data = await r.json()
                                peer_id = int(data.get('id'))
                                alive.append(peer_id)
                                self.last_seen[p] = time.time()
                                # if a peer reports a leader, record its last seen
                                reported_leader = data.get('leader')
                                if reported_leader:
                                    try:
                                        if int(reported_leader) == self.leader:
                                            self.leader_last_seen = time.time()
                                    except Exception:
                                        pass
                    except Exception:
                        continue
            alive.append(self.node_id)
            new_leader = max(alive)
            if new_leader != self.leader:
                logging.info(f"Node {self.node_id}: leader changed {self.leader} -> {new_leader}")
                self.leader = new_leader
            await asyncio.sleep(2)

    async def leader_monitor_loop(self):
        # Ensure leader liveness and run election if needed
        while True:
            # if no leader known, start election
            if self.leader is None:
                await self.start_election()
            else:
                # check leader last seen time; if stale, start election
                if time.time() - self.leader_last_seen > (self.election_timeout + 1) and not self.election_in_progress:
                    logging.info(f"Node {self.node_id}: leader {self.leader} stale, starting election")
                    await self.start_election()
            await asyncio.sleep(1)

    def _peer_id_from_address(self, addr: str):
        # addr expected like host:port
        try:
            port = int(addr.split(':')[1])
            return port - 8000
        except Exception:
            return None

    async def start_election(self):
        if self.election_in_progress:
            return
        self.election_in_progress = True
        logging.info(f"Node {self.node_id}: initiating election")
        higher_responded = False
        async with aiohttp.ClientSession() as s:
            for p in self.peers:
                pid = self._peer_id_from_address(p)
                if pid is None:
                    continue
                if pid > self.node_id:
                    try:
                        async with s.post(f"http://{p}/election", json={'id': self.node_id}, timeout=2) as r:
                            if r.status == 200:
                                j = await r.json()
                                if j.get('response') == 'ok':
                                    higher_responded = True
                    except Exception:
                        continue
        if not higher_responded:
            # become leader
            logging.info(f"Node {self.node_id}: becoming coordinator")
            self.leader = self.node_id
            self.leader_last_seen = time.time()
            # announce coordinator
            async with aiohttp.ClientSession() as s:
                for p in self.peers:
                    try:
                        await s.post(f"http://{p}/coordinator", json={'leader': self.node_id}, timeout=2)
                    except Exception:
                        continue
        else:
            # wait for coordinator announcement within timeout
            wait_until = time.time() + self.election_timeout
            while time.time() < wait_until:
                if self.leader is not None:
                    break
                await asyncio.sleep(0.2)
        self.election_in_progress = False

    async def handle_heartbeat(self, request):
        return web.json_response({'id': self.node_id, 'leader': self.leader})

    async def handle_election(self, request):
        body = await request.json()
        candidate = int(body.get('id'))
        # if this node has higher id, respond and start its own election
        if self.node_id > candidate:
            # notify candidate we are alive
            asyncio.create_task(self.start_election())
            return web.json_response({'response': 'ok'})
        return web.json_response({'response': 'no'})

    async def handle_coordinator(self, request):
        body = await request.json()
        leader = int(body.get('leader'))
        logging.info(f"Node {self.node_id}: received coordinator announcement: {leader}")
        self.leader = leader
        self.leader_last_seen = time.time()
        return web.json_response({'ok': True})

    async def handle_pubkey(self, request):
        return web.Response(body=serialize_public_key(self.pk))

    async def handle_submit(self, request):
        data = await request.json()
        tx = data.get('tx')
        logging.info(f"Node {self.node_id}: received submit tx={tx} mode={self.mode} leader={self.leader}")
        if self.mode == 'A':
            # Paxos: only leader accepts client submissions
            if self.leader != self.node_id:
                logging.info(f"Node {self.node_id}: reject submit because not leader, leader={self.leader}")
                return web.json_response({'error': 'not leader', 'leader': self.leader}, status=400)
            await self.paxos_propose(tx)
            logging.info(f"Node {self.node_id}: submit accepted for Paxos tx={tx}")
            return web.json_response({'status': 'submitted'})
        else:
            # PBFT: primary handles submit
            if self.leader != self.node_id:
                logging.info(f"Node {self.node_id}: reject submit because not primary, leader={self.leader}")
                return web.json_response({'error': 'not primary', 'leader': self.leader}, status=400)
            await self.pbft_propose(tx)
            logging.info(f"Node {self.node_id}: submit accepted for PBFT tx={tx}")
            return web.json_response({'status': 'submitted'})

    # Paxos handlers
    async def handle_paxos_prepare(self, request):
        body = await request.json()
        pid = body.get('proposal_id')
        tx = body.get('tx')
        if self.promised_id is None or pid > self.promised_id:
            self.promised_id = pid
            logging.info(f"Node {self.node_id}: Paxos promise pid={pid} tx={tx} accepted={self.accepted}")
            # return any previously accepted proposal so proposer can choose
            return web.json_response({'promise': True, 'accepted': self.accepted})
        logging.info(f"Node {self.node_id}: Paxos promise reject pid={pid} current_promised={self.promised_id}")
        return web.json_response({'promise': False})

    async def handle_paxos_accept(self, request):
        body = await request.json()
        pid = body.get('proposal_id')
        tx = body.get('tx')
        if self.promised_id is None or pid >= self.promised_id:
            self.promised_id = pid
            self.accepted = (pid, tx)
            logging.info(f"Node {self.node_id}: Paxos accept pid={pid} tx={tx}")
            # persist accepted to stable storage
            try:
                with open(self.accepted_file, 'w') as f:
                    json.dump({'proposal_id': pid, 'tx': tx}, f)
            except Exception:
                pass
            return web.json_response({'accepted': True})
        logging.info(f"Node {self.node_id}: Paxos accept reject pid={pid} current_promised={self.promised_id}")
        return web.json_response({'accepted': False})

    async def handle_paxos_learn(self, request):
        body = await request.json()
        tx = body.get('tx')
        if tx:
            logging.info(f"Node {self.node_id}: Paxos learn tx={tx}")
            await self.append_ledger(tx)
            return web.json_response({'learned': True})
        return web.json_response({'learned': False})

    async def paxos_propose(self, tx):
        # generate monotonic proposal id: ms timestamp * 100 + node_id
        proposal_id = int(time.time() * 1000) * 100 + self.node_id
        logging.info(f"Node {self.node_id}: Paxos propose tx={tx} proposal_id={proposal_id}")
        promises = 0
        accepts = 0
        majority = (self.n // 2) + 1
        highest_accepted = None
        async with aiohttp.ClientSession() as s:
            # send prepare
            for p in self.peers:
                try:
                    async with s.post(f"http://{p}/paxos/prepare", json={'proposal_id': proposal_id, 'tx': tx}, timeout=2) as r:
                        if r.status == 200:
                            j = await r.json()
                            if j.get('promise'):
                                promises += 1
                                acc = j.get('accepted')
                                if acc:
                                    # acc is [pid, tx]
                                    try:
                                        apid, atx = acc
                                        if highest_accepted is None or apid > highest_accepted[0]:
                                            highest_accepted = (apid, atx)
                                    except Exception:
                                        pass
                except Exception:
                    continue
            # include self promise
            promises += 1
            logging.info(f"Node {self.node_id}: Paxos prepare responses={promises}/{self.n} highest_accepted={highest_accepted}")
            # choose tx based on highest accepted among responders
            if highest_accepted is not None:
                chosen_tx = highest_accepted[1]
            else:
                chosen_tx = tx
            if promises >= majority:
                # send accept requests
                for p in self.peers:
                    try:
                        async with s.post(f"http://{p}/paxos/accept", json={'proposal_id': proposal_id, 'tx': chosen_tx}, timeout=2) as r:
                            if r.status == 200:
                                j = await r.json()
                                if j.get('accepted'):
                                    accepts += 1
                    except Exception:
                        continue
                # include self accept
                # set own accepted and persist
                self.promised_id = proposal_id
                self.accepted = (proposal_id, chosen_tx)
                try:
                    with open(self.accepted_file, 'w') as f:
                        json.dump({'proposal_id': proposal_id, 'tx': chosen_tx}, f)
                except Exception:
                    pass
                accepts += 1
            logging.info(f"Node {self.node_id}: Paxos accept responses={accepts}/{self.n}")
            if accepts >= majority:
                # commit: append locally and notify peers to learn
                await self.append_ledger(chosen_tx)
                logging.info(f"Paxos: tx committed by leader {self.node_id}: {chosen_tx}")
                # notify learners
                for p in self.peers:
                    try:
                        await s.post(f"http://{p}/paxos/learn", json={'tx': chosen_tx}, timeout=2)
                    except Exception:
                        continue
            else:
                logging.info(f"Node {self.node_id}: Paxos did not reach accept majority for proposal_id={proposal_id}")

    # PBFT handlers
    async def handle_pbft_preprepare(self, request):
        body = await request.json()
        view = body.get('view')
        seq = body.get('sequence')
        tx = body.get('tx')
        signature = bytes.fromhex(body.get('signature')) if body.get('signature') else None
        primary = int(body.get('primary')) if body.get('primary') is not None else None
        # compute digest
        digest = hashlib.sha256(json.dumps({'view': view, 'sequence': seq, 'tx': tx}, sort_keys=True).encode()).digest()
        logging.info(f"Node {self.node_id}: PBFT preprepare received seq={seq} view={view} primary={primary} tx={tx}")
        # verify signature if present
        if signature and primary is not None:
            # get public key of primary
            if primary == self.node_id:
                pk = self.pk
            else:
                addr = f"node{primary}:{8000+primary}"
                pk = self.peer_keys.get(addr)
            if pk is None:
                logging.info(f"Node {self.node_id}: PBFT preprepare reject unknown primary={primary}")
                return web.json_response({'ok': False, 'error': 'unknown primary'})
            if not verify(pk, digest, signature):
                logging.info(f"Node {self.node_id}: PBFT preprepare invalid signature for seq={seq}")
                return web.json_response({'ok': False, 'error': 'invalid signature'})
        # record pre-prepare
        self.preprepares[seq] = {'view': view, 'tx': tx, 'digest': digest.hex(), 'primary': primary}
        return web.json_response({'ok': True})

    async def handle_pbft_prepare(self, request):
        body = await request.json()
        seq = body.get('sequence')
        signer = int(body.get('signer'))
        signature = bytes.fromhex(body.get('signature')) if body.get('signature') else None
        digest_hex = body.get('digest')
        logging.info(f"Node {self.node_id}: PBFT prepare received seq={seq} signer={signer}")
        # verify signer key
        if signer == self.node_id:
            pk = self.pk
        else:
            addr = f"node{signer}:{8000+signer}"
            pk = self.peer_keys.get(addr)
        if pk is None or signature is None:
            logging.info(f"Node {self.node_id}: PBFT prepare reject unknown signer or missing signature seq={seq} signer={signer}")
            return web.json_response({'ok': False, 'error': 'unknown signer or missing signature'})
        # verify signature on digest
        try:
            digest = bytes.fromhex(digest_hex)
        except Exception:
            logging.info(f"Node {self.node_id}: PBFT prepare bad digest seq={seq}")
            return web.json_response({'ok': False, 'error': 'bad digest'})
        if not verify(pk, digest, signature):
            logging.info(f"Node {self.node_id}: PBFT prepare invalid signature seq={seq} signer={signer}")
            return web.json_response({'ok': False, 'error': 'invalid signature'})
        # ensure we have matching preprepare digest
        pre = self.preprepares.get(seq)
        if pre is None or pre.get('digest') != digest_hex:
            logging.info(f"Node {self.node_id}: PBFT prepare reject no matching preprepare seq={seq}")
            return web.json_response({'ok': False, 'error': 'no matching preprepare'})
        self.prepares.setdefault(seq, set()).add(signer)
        logging.info(f"Node {self.node_id}: PBFT prepare quorum size={len(self.prepares[seq])} for seq={seq}")
        # check for prepare quorum and broadcast commit if quorum reached
        f = (self.n - 1) // 3
        if len(self.prepares[seq]) >= (2 * f + 1):
            logging.info(f"Node {self.node_id}: PBFT prepare quorum reached seq={seq}, broadcasting commit")
            # broadcast commit
            async with aiohttp.ClientSession() as s:
                for p in self.peers:
                    try:
                        await s.post(f"http://{p}/pbft/commit", json={'sequence': seq, 'signer': self.node_id, 'signature': sign(self.sk, bytes.fromhex(pre.get('digest'))).hex(), 'digest': pre.get('digest')}, timeout=2)
                    except Exception:
                        continue
            # add our own commit
            self.commits.setdefault(seq, set()).add(self.node_id)
        return web.json_response({'ok': True})

    async def handle_pbft_commit(self, request):
        body = await request.json()
        seq = body.get('sequence')
        signer = int(body.get('signer'))
        signature = bytes.fromhex(body.get('signature')) if body.get('signature') else None
        digest_hex = body.get('digest')
        logging.info(f"Node {self.node_id}: PBFT commit received seq={seq} signer={signer}")
        # verify signer public key
        if signer == self.node_id:
            pk = self.pk
        else:
            addr = f"node{signer}:{8000+signer}"
            pk = self.peer_keys.get(addr)
        if pk is None or signature is None:
            logging.info(f"Node {self.node_id}: PBFT commit reject unknown signer or missing signature seq={seq} signer={signer}")
            return web.json_response({'ok': False, 'error': 'unknown signer or missing signature'})
        try:
            digest = bytes.fromhex(digest_hex)
        except Exception:
            logging.info(f"Node {self.node_id}: PBFT commit bad digest seq={seq}")
            return web.json_response({'ok': False, 'error': 'bad digest'})
        if not verify(pk, digest, signature):
            logging.info(f"Node {self.node_id}: PBFT commit invalid signature seq={seq} signer={signer}")
            return web.json_response({'ok': False, 'error': 'invalid signature'})
        # ensure preprepare matches digest
        pre = self.preprepares.get(seq)
        if pre is None or pre.get('digest') != digest_hex:
            logging.info(f"Node {self.node_id}: PBFT commit reject no matching preprepare seq={seq}")
            return web.json_response({'ok': False, 'error': 'no matching preprepare'})
        self.commits.setdefault(seq, set()).add(signer)
        logging.info(f"Node {self.node_id}: PBFT commit quorum size={len(self.commits[seq])} for seq={seq}")
        # commit when 2f+1 commits
        f = (self.n - 1) // 3
        if len(self.commits[seq]) >= (2 * f + 1):
            tx = self.preprepares.get(seq).get('tx')
            if tx:
                # append only once
                await self.append_ledger(tx)
                logging.info(f"PBFT: committed seq={seq} tx={tx}")
        return web.json_response({'ok': True})

    async def pbft_propose(self, tx):
        # primary increments sequence and sends pre-prepare
        self.sequence += 1
        seq = self.sequence
        logging.info(f"Node {self.node_id}: PBFT propose seq={seq} tx={tx}")
        # create digest of the preprepare content
        pre_obj = {'view': self.view, 'sequence': seq, 'tx': tx}
        digest = hashlib.sha256(json.dumps(pre_obj, sort_keys=True).encode()).digest()
        signature = sign(self.sk, digest).hex()
        payload = {'view': self.view, 'sequence': seq, 'tx': tx, 'primary': self.node_id, 'signature': signature}
        async with aiohttp.ClientSession() as s:
            # send preprepare to peers
            for p in self.peers:
                try:
                    await s.post(f"http://{p}/pbft/preprepare", json=payload, timeout=2)
                except Exception:
                    continue
            logging.info(f"Node {self.node_id}: PBFT preprepare broadcast seq={seq}")
            # record our own preprepare
            self.preprepares[seq] = {'view': self.view, 'tx': tx, 'digest': digest.hex(), 'primary': self.node_id}
            # broadcast prepare (signed digest)
            prepare_msg = {'sequence': seq, 'signer': self.node_id, 'digest': digest.hex(), 'signature': sign(self.sk, digest).hex()}
            for p in self.peers:
                try:
                    await s.post(f"http://{p}/pbft/prepare", json=prepare_msg, timeout=2)
                except Exception:
                    continue
            logging.info(f"Node {self.node_id}: PBFT prepare broadcast seq={seq}")
            # locally add our prepare
            self.prepares.setdefault(seq, set()).add(self.node_id)
            # wait for prepare quorum
            f = (self.n - 1) // 3
            wait_until = time.time() + 5
            while time.time() < wait_until:
                if len(self.prepares.get(seq, set())) >= (2 * f + 1):
                    break
                await asyncio.sleep(0.1)
            # when prepare quorum reached, broadcast commit
            if len(self.prepares.get(seq, set())) >= (2 * f + 1):
                commit_msg = {'sequence': seq, 'signer': self.node_id, 'digest': digest.hex(), 'signature': sign(self.sk, digest).hex()}
                for p in self.peers:
                    try:
                        await s.post(f"http://{p}/pbft/commit", json=commit_msg, timeout=2)
                    except Exception:
                        continue
                self.commits.setdefault(seq, set()).add(self.node_id)
                logging.info(f"Node {self.node_id}: PBFT commit broadcast seq={seq}")
            # wait for commit quorum and rely on handlers to append ledger
            wait_until = time.time() + 5
            while time.time() < wait_until:
                if len(self.commits.get(seq, set())) >= (2 * f + 1):
                    break
                await asyncio.sleep(0.1)
            logging.info(f"Node {self.node_id}: PBFT propose complete seq={seq} commit_count={len(self.commits.get(seq, set()))}")

    async def append_ledger(self, tx):
        async with asyncio.Lock():
            with open(self.ledger_file, 'a') as f:
                f.write(tx + '\n')


if __name__ == '__main__':
    n = Node()
    asyncio.run(n.start())
