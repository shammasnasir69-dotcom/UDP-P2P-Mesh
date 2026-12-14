# UDP P2P Mesh Network (EC-330 Computer Networks)

Decentralized group chat and distributed file storage over UDP. No central server.

## Quick start (WSL2)

1. Open **WSL2** (Ubuntu) and check Python 3:

```bash
python3 --version
```

2. Go to the project folder (the one that contains `main.py`). Quote the path if it has spaces:

```bash
cd "/mnt/e/cn project/UDP-P2P-Mesh"
```

3. Install the one dependency (needs internet, only once):

```bash
pip3 install -r requirements.txt
```

If you get `externally-managed-environment`, use a virtual environment instead (then run `source venv/bin/activate` in every terminal before `python3 main.py`):

```bash
sudo apt install -y python3-venv
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

4. Open at least four WSL terminals in that folder. In each, run these two lines, using a **different port** in each (`5001`, `5002`, `5003`, `5004`):

```bash
export P2P_SECRET=demo123
python3 main.py 5001
```

5. After a few seconds, type `1` in any terminal. You should see the other three peers. The project is now running.

6. To try it: type `3` to send a group message. To share a file, type `5` and enter its full path (without quotes). To download one, type `6` and enter its number. Type `8` to exit.

**If something goes wrong**

- `python3: command not found`: run `sudo apt update && sudo apt install -y python3 python3-pip`.
- `No module named 'cryptography'`: run step 3 again (and activate the venv if you use one).
- Peers do not see each other: use the same secret in every terminal, a different port in each, and run **all peers inside WSL2** (see Limitations).
- Port already in use: close the old peer terminal using that port.
- `Failed to start the systemd user session` at WSL startup: harmless, ignore it.

The rest of this file explains how to test each feature.

## Project overview

- Discovery: UDP broadcast on port `5000` (every 3 s, peer timeout 10 s)
- Peers: ports `5001`, `5002`, `5003`, `5004` (`5005` for the join test)
- Chunk size 64 KB, 2 replicas per chunk, AES-256-GCM encryption

All commands are for **WSL2 (bash)**, run from the project folder.

## 1. Setup

```bash
cd "/mnt/e/cn project/UDP-P2P-Mesh"
pip3 install -r requirements.txt
```

Tip: the project also works from `/mnt/e/...`, but disk access there is slow. For faster file transfers, copy the project into your Linux home (`cp -r "/mnt/e/cn project/UDP-P2P-Mesh" ~/` then `cd ~/UDP-P2P-Mesh`).

## 2. Automated tests

```bash
python3 -m compileall -q .
python3 -m unittest discover -v
```

Expected: `OK` with no failures (the full suite is 29 tests, including the 7 replica repair tests).

Run one group at a time:

```bash
python3 -m unittest tests.test_parallel_download -v
python3 -m unittest tests.test_peer_lifecycle -v
python3 -m unittest tests.test_replica_repair -v
```

Module checks:

```bash
python3 test_file_sharing.py
python3 -m chunking_and_metadata.chunking_metadata
python3 -m storage_on_each_peer.peer_storage
python3 -m replica_placement.replica_placement
python3 -m new_peers_and_departures.peer_lifecycle
python3 -m reliability_and_parallel_download.parallel_download
```

The last command also runs a **simulated** packet-loss benchmark (0%, 5%, 10%).

## 3. Start four peers

Open four WSL terminals in the project folder. Run one block in each.

```bash
export P2P_SECRET=demo123
python3 main.py 5001
```
```bash
export P2P_SECRET=demo123
python3 main.py 5002
```
```bash
export P2P_SECRET=demo123
python3 main.py 5003
```
```bash
export P2P_SECRET=demo123
python3 main.py 5004
```

Without `P2P_SECRET`, the program asks for the secret. It must be the same on all peers.
`export` only lasts for that terminal, so repeat it in every new terminal. You can also use one line: `P2P_SECRET=demo123 python3 main.py 5001`.

## 4. Menu

| Input | Action | Further input |
|---|---|---|
| `1` | Show active peers | none |
| `2` | Private message | peer ID, then message |
| `3` | Group message | message |
| `4` | Show stored files and chunks | none |
| `5` | Distribute a file | full file path, without quotes |
| `6` | Download a file | file number |
| `7` | Show replica health | none |
| `8` | Exit (graceful leave) | none |

## 5. Live tests

### 5.1 Discovery
On every peer type `1`. Each should list the other three.

### 5.2 Group chat and ordering
On 5001, send these one after another:

```text
3
message 1
3
message 2
3
message 3
```

Expected: 5002, 5003 and 5004 show all three, in order, once each. 5001 shows `Group message delivered to 3/3 peers.`
Each message is tried up to 3 times, 1 s apart.

### 5.3 Private message
On 5001 type `2`, then the ID shown for port 5002, then `private test`.
Only 5002 should show it.

### 5.4 Share two files (at least 2 MB) from every peer
In a fifth WSL terminal, in the project folder:

```bash
python3 -c "import os; [open('share_%d_%d.bin'%(p,i),'wb').write(os.urandom(2*1024*1024)) for p in range(5001,5005) for i in (1,2)]"
```

On each peer type `5`, then the path. Repeat for its second file.

| Peer | Paths to enter |
|---|---|
| 5001 | `share_5001_1.bin`, `share_5001_2.bin` |
| 5002 | `share_5002_1.bin`, `share_5002_2.bin` |
| 5003 | `share_5003_1.bin`, `share_5003_2.bin` |
| 5004 | `share_5004_1.bin`, `share_5004_2.bin` |

Expected: `Remote failed copies: 0`.

### 5.5 Check distribution and replicas
Do this **before any download**, because a downloading peer keeps all the chunks it fetches.

On each peer type `4`, then `7`. All files should show `OK`.

In the fifth terminal:

```bash
ls -l peer_storage_5001/chunks
python3 -c "import glob,json,os; ps=glob.glob('peer_storage_500*'); [print(m['filename'], 'chunks', m['chunk_count'], {p[-4:]: sum(os.path.exists(p+'/chunks/'+m['file_id']+'_'+str(i)+'.chunk') for i in range(m['chunk_count'])) for p in ps}, 'min copies', min(sum(os.path.exists(p+'/chunks/'+m['file_id']+'_'+str(i)+'.chunk') for p in ps) for i in range(m['chunk_count']))) for m in [json.load(open(f)) for f in glob.glob('peer_storage_5001/manifests/*.json')]]"
```

Expected: `min copies` is at least 2, and no peer's count equals the total number of chunks.

### 5.6 New peer joins
Open another WSL terminal:

```bash
export P2P_SECRET=demo123
python3 main.py 5005
```

Wait about 30 s, then type `4` (it has its share of chunks) and `7`.

### 5.7 Multi-source download
On 5005 type `6`, then the number of a `share_...` file.

Expected: `Download SUCCESS`, `Hash OK : True`, and chunk sources from at least two peer IDs.

Compare the hashes (change the file name to match):

```bash
sha256sum share_5001_1.bin downloads/share_5001_1.bin
```

The two hashes must be identical.

### 5.8 Source fails during a download
This needs a larger file and slower serving, so that you have time to close a terminal.

1. Exit all peers with `8`. In the fifth terminal, create an 8 MB file:

```bash
python3 -c "import os; open('big.bin','wb').write(os.urandom(8*1024*1024))"
```

2. Restart 5001 to 5004, adding this line **before** `python3 main.py`:

```bash
export P2P_TEST_SERVE_DELAY=5
```

3. On 5002 type `5`, then `big.bin`. Wait for the distribution result.
4. On 5001 type `6`, then the number of `big.bin`.
5. After about 8 seconds, close the **5003** terminal.

Expected: many `could not supply chunk` messages, then `Download SUCCESS` and `Hash OK : True`. It takes about a minute.

Afterwards, exit the peers and clear the delay in each terminal:

```bash
unset P2P_TEST_SERVE_DELAY
```

### 5.9 Graceful leave and crash
- Graceful: type `8` on 5004. Others show `Peer left the network`.
- Crash: close the 5003 terminal. Others report it after about 10 s.

With at least two peers still running, wait about 30 s and type `7`. Files should return to `OK`. A chunk is lost if every peer holding it goes down before it is copied again.

### 5.10 Encryption
Start a peer with a different secret:

```bash
export P2P_SECRET=wrong
python3 main.py 5006
```

Expected: it does not see the other peers, and they do not see it.

## 6. Additional features

Beyond the basic requirements, the project has the features below. Private messages (5.3), encryption (5.10) and re-replication after a leave or crash (5.9) are tested above.

For 6.1 to 6.4, run four peers with at least one file distributed (5.4). Run the `python3 -c` commands in the fifth terminal.

### 6.1 Damaged chunk is detected and repaired
Damage one chunk on 5002:

```bash
python3 -c "import glob; f=glob.glob('peer_storage_5002/chunks/*.chunk')[0]; open(f,'wb').write(b'bad'); print(f)"
```

Wait about 70 s (the peer removes the bad copy and the chunk is copied again), then check every stored chunk against its hash:

```bash
python3 -c "import glob,json,hashlib,os; h={m['file_id']:m['chunk_hashes'] for m in (json.load(open(f)) for f in glob.glob('peer_storage_500*/manifests/*.json'))}; bad=[c for c in glob.glob('peer_storage_500*/chunks/*.chunk') for i,n in [os.path.basename(c)[:-6].rsplit('_',1)] if hashlib.sha256(open(c,'rb').read()).hexdigest()!=h[i][int(n)]]; print('damaged:',bad)"
```

Expected: `damaged: []`, and option `7` shows `OK`.

### 6.2 Unregistered chunks are recovered
Type `8` on 5003, then in the fifth terminal:

```bash
rm peer_storage_5003/index.json
```

Restart 5003, wait about 70 s, then type `4`. Its chunks should be listed again. Type `7`: all files `OK`.

### 6.3 Persistent peer identity
Note the `Persistent Peer ID` of 5002, type `8`, and start it again. The ID is the same.

```bash
cat peer_storage_5002/peer_id.txt
```

### 6.4 Storage view and replica health
Type `4` to list the chunk numbers held by a peer. Type `7` to list any chunk with fewer than 2 live replicas.

### 6.5 Packet-loss measurements (simulated)

```bash
python3 -m reliability_and_parallel_download.parallel_download
```

Expected: average time, throughput and retransmissions at 0%, 5% and 10% loss. Use these as simulated results in your report, not as live network results.

## 7. Reset test data (optional)

This **deletes** peer IDs, stored chunks and downloads. Close all peers first and back up anything you need.

```bash
rm -rf peer_storage_500* downloads
rm -f share_*.bin big.bin
```

## 8. Limitations

- No congestion control.
- One shared secret; chunks on disk are not encrypted.
- Live packet loss is not injected; the loss benchmark is simulated.
- `P2P_TEST_SERVE_DELAY` is for testing only.
- Run **all peers inside WSL2**. WSL2 has its own virtual network, so mixing WSL2 peers with Windows peers will usually break discovery (the `255.255.255.255` broadcast does not cross between them).
- File locking uses `msvcrt` on Windows and `fcntl` on Linux/WSL; the code picks the right one automatically.

/mnt/c/Users/Digital Technologies/Desktop/5 semester/cg/lab reports/Baig lab CG 5.docx
/mnt/c/Users/Digital Technologies/Desktop/5 semester/cg/lab reports/lab 2 cg.pdf