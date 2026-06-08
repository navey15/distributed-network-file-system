[![Review Assignment Due Date](https://classroom.github.com/assets/deadline-readme-button-22041afd0340ce965d47ae6ef1cefeee28c7c493a6346c4f15d667ab976d596c.svg)](https://classroom.github.com/a/0ek2UV58)

# Distributed Collaborative Text Store – Comprehensive README

"FSD: Pompy" and "FSD: Puri" (Feature Specification Documents) sections below jointly describe all implemented functionality with deep internal design notes, algorithms, operational commands, and usage flows.

---

## 1. High-Level Overview

This codebase implements a multi–storage-server collaborative text system with:
* A single Naming Server (NM) coordinating metadata, routing, execution, replication triggers, access control and logging.
* Multiple Storage Servers (SS) each storing a partition of files (primary responsibility) plus replica copies.
* Multiple concurrent Clients performing CRUD + advanced operations (WRITE, STREAM, EXEC, CHECKPOINTS, ACCESS REQUESTS, FOLDER ops).
* Sentence-level editing with conflict-aware remapping, punctuation formatting, undo, checkpointing, replication and a continuously mirrored backup store.

Key Guarantees:
* Efficient metadata lookup (Trie + Hash+LRU) in O(L) cold / O(1) hot, L = filename length.
* Fine-grained locking: only the sentence being edited is locked.
* Safe concurrent writes: index remapping prevents stale overwrites.
* Latency-optimized client acknowledgments (CREATE/WRITE acked before background propagation).
* EXEC executes directly on the NM (not on SS) with streaming outputs.
* Undo reverts only the last committed change per file (single-level), regardless of author.
* Spaces and punctuation are explicitly normalized; no stray space before single-character delimiters (., !, ?). Merging logic respects punctuation.
* Duplicate access requests are rejected (unique pending entry per (filename, requester)).
* VIEW tolerates unrecognized flags (e.g. `VIEW -g` behaves like plain `VIEW`).

---

## 2. Repository Layout

```
.
├── Makefile
├── README.md
├── common/                       # Shared protocol, utils, networking
│   ├── protocol.h
│   ├── network.c
│   ├── network.h
│   ├── utils.c
│   └── utils.h
├── naming_server/                # NM (metadata, routing, replication control, execution)
│   ├── Makefile
│   ├── naming_server             # binary
│   ├── naming_server.c
│   ├── nm_storage.c
│   ├── nm_storage.h
│   ├── storage_server/           # helper SS source (build integration)
│   │   └── storage_server.c
│   └── logs/
│       └── nm_logs.txt
├── storage_server/               # SS (CRUD, WRITE engine, locks, undo, checkpoints, backup mirroring)
│   ├── Makefile
│   ├── storage_server            # binary
│   ├── storage_server.c
│   ├── data/
│   │   └── ss_storage/
│   │       ├── backup/           # continuous mirrors (never deleted)
│   │       │   ├── a2.txt
│   │       │   ├── g.txt
│   │       │   ├── h.txt
│   │       │   ├── hair,
│   │       │   ├── hair.txt
│   │       │   ├── j.txt
│   │       │   ├── l.txt
│   │       │   ├── o.txt
│   │       │   ├── papa
│   │       │   └── tal.txt
│   │       ├── SS1/
│   │       │   ├── A
│   │       │   ├── a.txt
│   │       │   ├── a2.txt
│   │       │   ├── aujla.txt
│   │       │   ├── b.txt
│   │       │   ├── bla.txt
│   │       │   ├── c.txt
│   │       │   ├── conc.txt
│   │       │   ├── d.txt
│   │       │   ├── hair,
│   │       │   ├── hair.txt
│   │       │   ├── hello.txt
│   │       │   ├── input.txt
│   │       │   ├── j.txt
│   │       │   ├── l.txt
│   │       │   ├── o.txt
│   │       │   ├── p.t
│   │       │   ├── roh.txt
│   │       │   ├── yo.txt
│   │       │   ├── bala/
│   │       │   ├── checkpoints/
│   │       │   │   └── bla.txt/
│   │       │   │       └── 1.chk
│   │       │   ├── navey/
│   │       │   │   └── p.txt
│   │       │   ├── poa/
│   │       │   │   ├── tal.txt
│   │       │   │   └── checkpoints/
│   │       │   │       └── tal.txt/
│   │       │   │           └── 2.chk
│   │       │   └── test/
│   │       │       ├── yeye.txt
│   │       │       └── checkpoints/
│   │       │           └── yeye.txt/
│   │       │               └── 2.chk
│   │       ├── SS2/
│   │       │   └── file2.txt
│   │       ├── SS3/
│   │       │   ├── f2.txt
│   │       │   ├── file3.txt
│   │       │   └── file4.txt
│   │       └── SS4/
│   │           └── f3.txt
│   └── logs/
│       ├── SS1_logs.txt
│       └── SS4_logs.txt
├── client/                      # Interactive CLI client
│   ├── Makefile
│   ├── client                   # binary
│   └── client.c
└── logs/                        # (if consolidated or additional runtime logs)
```

Note: Runtime-created files (new user folders, checkpoint tags, backups for newly created files) will appear dynamically under the shown directory skeleton.

Important Physical Paths:
* Primary files: `data/ss_storage/SS<ID>/<folder?>/<file>`
* Continuous backups (never deleted): `data/ss_storage/backup/<folder?>/<file>`
* Checkpoints (folder-local): `<parent>/checkpoints/<filename>/<tag>.chk`

---

## 3. Message Protocol Summary

Selected `protocol.h` enums (not exhaustive here):
* Client→NM: `MSG_CREATE_FILE`, `MSG_READ_FILE`, `MSG_WRITE_FILE`, `MSG_DELETE_FILE`, `MSG_VIEW_FILES`, `MSG_INFO_FILE`, `MSG_STREAM_FILE`, `MSG_EXEC_FILE`, access request suite, folder & checkpoint suite.
* NM→SS: `MSG_CREATE_FILE_SS`, `MSG_DELETE_FILE_SS`, `MSG_WRITE_FILE_SS`, folder MOVE / CREATE, metadata update.
* Client→SS (direct): `MSG_READ_REQUEST`, `MSG_WRITE_REQUEST`, `MSG_STREAM_REQUEST`, `MSG_EXEC_READ_REQUEST` (special fetch for EXEC logging).
* SS→NM: `MSG_UPDATE_METADATA`, heartbeats.
* NM→Client: `MSG_SS_INFO`, metadata responses, execution streaming (`MSG_EXEC_OUTPUT`, `MSG_EXEC_DONE`).

Error Codes include: `ERR_FILE_NOT_FOUND`, `ERR_ACCESS_DENIED`, `ERR_SENTENCE_LOCKED`, `ERR_INVALID_INDEX`, `ERR_INVALID_WORD_INDEX`, `ERR_REQUEST_ALREADY_EXISTS`, etc.

---

## 4. Algorithms & Data Structures (FSD: Pompy)

### 4.1 File Metadata Lookup
Data Structures:
1. Trie: 256 child pointers per node (ASCII). Lookup cost O(L) where L = filename length (never O(N)).
2. Hash+LRU Cache: Hash table (power-of-two bucket sizing ≥ 2× capacity) + doubly linked list – `cache_get` and `cache_put` are expected O(1). Promotes hot entries to front, evicts tail when full.

Path:
```
lookup(filename):
    meta = cache_get(filename)        // O(1) if cached
    if !meta:
            meta = trie_search(root, filename)  // O(L)
            if meta: cache_put(filename, meta)
```
Time Complexity Summary:
* Cold exact lookup: O(L)
* Hot exact lookup: O(1)
* LIST ALL (VIEW -a): O(N · L̄) for full traversal (expected)
* Access request dedup scan: O(R) where R = pending requests (bounded array)

### 4.2 Storage Server Selection
On CREATE:
* Primary selection: round-robin pointer (static `last_selected`) – O(1).
* Replica selection: `replicas_pick_alternate(primary)` scans SS registry until first alive non-primary – O(S) worst-case, S = ss_count (small). On success, sets replica mapping.
On READ / WRITE routing:
* `replicas_pick_alive_for_access(filename, primary)` returns primary if alive (O(1)); else linear scan across replica IDs (≤ configured replicas) – O(R).
Fault Handling:
* Heartbeat thread updates `is_alive`; fallback to replica on failure; recovery triggers best-effort rehydrate (push from alive replica).

### 4.3 Sentence-Level Concurrency & Remap
During WRITE:
* Acquire sentence lock `(filename, sentence_idx)`.
* Capture `original_sentence_snapshot` and `prev_sentence_snapshot`.
* Interactive inserts mutate word array; punctuation-aware merging rules:
    - Append before standalone delimiter → insert before.
    - Append after word ending in delimiter → merge content before delimiter.
    - Insertion after word ending in delimiter with new token merges (no token count increase).
* On commit (ETIRW): re-read latest file under file-level commit mutex, remap target index:
    1. Exact trimmed match of original sentence at same index.
    2. Search entire sentence list for original snapshot.
    3. Anchor fallback: locate previous sentence snapshot; use anchor+1.
    4. Abort if mapping unsafe (client receives retry error).
* Split newly modified sentence into multiple sentences if delimiters appear in inserted content.
* Normalize spacing: no space before single-character delimiter tokens, single space between non-punctuation tokens.

### 4.4 Undo (Single-Level)
* Per-file last content snapshot stored before commit.
* `UNDO <file>` restores previous full content regardless of author.
* Consumed after use (no multi-stack history) – constant memory overhead.

### 4.5 Continuous Backup Mirroring
* Every CREATE initializes empty backup file.
* Every WRITE commit / UNDO / REVERT / replication write updates backup copy path mirroring original folder structure.
* DELETE of original does not remove backup (survivability layer beyond checkpoints).

### 4.6 Checkpoints (Folder-Scoped)
* Path: `<parent>/checkpoints/<filename>/<tag>.chk`.
* Commands create, list, view, revert; revert triggers metadata recomputation and replication.
* Distinct from backup (static snapshot vs always-current mirror).

### 4.7 Caching & Access Requests
* Duplicate pending requests detected in O(R) scan (small bounded array). Rejected with `ERR_REQUEST_ALREADY_EXISTS` semantics (returned code -2 internally).
* VIEW -l triggers lazy metadata refresh if word/char counts are zero: fetch latest content, recompute counts, update cache and persistent trie.

### 4.8 Complexity Cheat Sheet
| Operation | Time |
|-----------|------|
| CREATE primary selection | O(1) |
| Replica alternate pick | O(S) |
| Lookup (cold) | O(L) |
| Lookup (hot cache) | O(1) |
| WRITE commit remap (search original) | O(M) where M = sentence count of file |
| Access request append (dedup check) | O(R) |
| Undo | O(1) |
| Backup write | O(C) where C = content length (file rewrite) |
| Checkpoint create | O(C) |

All loops bounded by practical file size / small server counts for this MVP.

---

## 5. Implemented Commands (FSD: Puri)

Each command lists: Purpose, Flow, Constraints, Example, Test Terminal Sequence.

### 5.1 VIEW
Purpose: List files accessible to user; flags `-a` (all files), `-l` (detailed), `-al` (combined). Unknown flags ignored (typo resilience → `VIEW -g` behaves like `VIEW`).
Example:
```
VIEW
VIEW -a
VIEW -l
VIEW -al
VIEW -g    # treated as plain VIEW
```
Test:
```
> VIEW -al
```

### 5.2 READ <filename>
Purpose: Fetch entire file content.
Flow: NM metadata lookup → SS routing → direct SS read.
Error Modes: file not found, access denied, SS unavailable.
Test:
```
> READ doc.txt
```

### 5.3 CREATE <filename>
Purpose: Create empty file on selected primary + best-effort replica.
Flow: NM round-robin pick → send to SS → early ACK to client → async replica.
Error Modes: exists, no SS available.
Test:
```
> CREATE report.txt
> VIEW
```

### 5.4 WRITE <filename> <sentence_number>
Purpose: Interactive sentence editing with word-level insertion (1-based indices for words), punctuation merging, dynamic sentence splitting.
Session Flow:
1. Lock target (or append index) if valid.
2. READY ack.
3. Repeated lines: `<word_index> <content>`.
4. `ETIRW` commit.
Rules:
* Append allowed only if last existing sentence ends with delimiter.
* Word index must be 1..current_length+1.
* Punctuation merging rules described in §4.3.
Errors: invalid sentence index, locked sentence, invalid word index, retry after remap failure.
Example:
```
WRITE story.txt 0
1 Once
2 upon
3 a
4 time.
ETIRW
```
Test:
```
> WRITE notes.txt 1
2 inserted
5 ending?
ETIRW
```

### 5.5 UNDO <filename>
Reverts last committed change (single level only). Different user may trigger. Fails if no history.
Test:
```
> UNDO notes.txt
```

### 5.6 INFO <filename>
Displays: owner, size, word count, char count, timestamps, last accessed user, access list.
Lazy refresh may populate counts if zero.
Test:
```
> INFO notes.txt
```

### 5.7 DELETE <filename>
Owner-only removal. Backup copy retained. Metadata and access entries removed.
Test:
```
> DELETE old.txt
```

### 5.8 STREAM <filename>
Word-by-word (0.1s delay) streaming from SS. NM supplies SS routing. On SS failure mid-stream, client sees error.
Test:
```
> STREAM story.txt
```

### 5.9 LIST
List all users (persistent union) registered historically.
Test:
```
> LIST
```

### 5.10 ADDACCESS / REMACCESS
Grant / remove access (owner only).
```
ADDACCESS -R file user2
ADDACCESS -W file user2
REMACCESS file user2
```
Test:
```
> ADDACCESS -R report.txt alice
> INFO report.txt
```

### 5.11 REQUESTACCESS / VIEWREQUESTS / APPROVEREQUEST / DENYREQUEST
Flow:
```
REQUESTACCESS file -R
Owner: VIEWREQUESTS
Owner: APPROVEREQUEST file user2 -R
```
Duplicate pending request auto-rejected. O(R) linear scan for dedup; R small.
Test:
```
> REQUESTACCESS secret.txt -W
> VIEWREQUESTS
> APPROVEREQUEST secret.txt bob -W
```

### 5.12 EXEC <filename>
Executes file content as shell commands ON THE NAMING SERVER. Output streamed via `MSG_EXEC_OUTPUT` messages; final `MSG_EXEC_DONE` terminator.
Special fetch uses `MSG_EXEC_READ_REQUEST` so SS logs EXEC not READ.
Test:
```
> EXEC script.txt
```

### 5.13 CREATEFOLDER / MOVE / VIEWFOLDER
Folder physical directories on each SS. MOVE performs physical rename and metadata update.
Examples:
```
CREATEFOLDER projects
MOVE report.txt projects
VIEWFOLDER projects
```
Test:
```
> CREATEFOLDER docs
> MOVE notes.txt docs
> VIEWFOLDER docs
```

### 5.14 CHECKPOINT / VIEWCHECKPOINT / REVERT / LISTCHECKPOINTS
Store snapshots in folder-local structure. Revert updates metadata + backup mirror.
Examples:
```
CHECKPOINT notes.txt v1
LISTCHECKPOINTS notes.txt
VIEWCHECKPOINT notes.txt v1
REVERT notes.txt v1
```
Test:
```
> CHECKPOINT story.txt intro
> LISTCHECKPOINTS story.txt
> REVERT story.txt intro
```

### 5.15 STREAM + WRITE Interplay
Writing does not block reading entire file or streaming other sentences; only target sentence locked.

### 5.16 Robust Flag Handling (Typo Tolerance)
`VIEW -g` or any unknown single-dash flag: ignored, fallback to plain VIEW (simple user convenience feature).

### 5.17 Backup Persistence
After DELETE, backup copy remains in `backup/` for manual recovery (distinct from checkpoints; not auto-restored).

---

## 6. Unique Features (Explicit List)
1. Content-based sentence remap (original + previous anchor) during WRITE commit avoids stale overwrite.
2. Punctuation-aware merging (append before delimiter; merge word with trailing delimiter token) removing awkward spaces.
3. Continuous backup mirroring on every mutation (WRITE, UNDO, REVERT, replication) surviving deletions.
4. Early ACK latency optimization (CREATE/WRITE acknowledge before replica/metadata completion).
5. EXEC specialized fetch (`MSG_EXEC_READ_REQUEST`) for accurate semantic logging (SS logs EXEC not READ).
6. Lazy metadata refresh on VIEW -l for zeroed word/char counts.
7. Duplicate access request rejection (per (file, requester) pending) prevents spam – immediate fail with internal code -2.
8. Flag typo tolerance (`VIEW -g` → treated as VIEW).
9. Folder-local checkpoint hierarchy enabling MOVE stability.
10. File-level commit mutex (serialization of apply phase) layered over sentence locks.

---

## 7. Logging & Observability
Each NM & SS log entry includes component, IP (or ss_id), action, filename (if applicable), outcome.
Special handlers ensure:
* STREAM logged as STREAM (not READ)
* UNDO logged as UNDO
* EXEC logged with START and SUCCESS statuses (and FETCH_FAILED on content fetch issues)

---

## 8. Error Handling Summary
Representative cases:
* WRITE invalid sentence index → `ERR_INVALID_INDEX`
* WRITE invalid word index (0 or > words+1) → `ERR_INVALID_WORD_INDEX`
* Locked sentence → `ERR_SENTENCE_LOCKED`
* Access denied → `ERR_ACCESS_DENIED`
* File exists on CREATE → `ERR_FILE_EXISTS`
* File missing → `ERR_FILE_NOT_FOUND`
* Duplicate access request → `ERR_REQUEST_ALREADY_EXISTS`
* Storage server unavailable → `ERR_SS_UNAVAILABLE`
* Remap failure / concurrency shift → prompts retry (treated as invalid index scenario to user)

All user-facing messages echo contextual human-readable text.

---

## 9. Build & Run

### 9.1 Compile
```bash
make clean && make -j
```

### 9.2 Launch Sequence (Example)
```bash
# Terminal 1 – Naming Server
cd naming_server
./naming_server 8081

# Terminal 2 – Storage Server 1 (primary capable)
cd storage_server
./storage_server SS1 8081 127.0.0.1 9001 10001

# Terminal 3 – Storage Server 2 (replica candidate)
cd storage_server
./storage_server SS2 8081 127.0.0.1 9002 10002

# Terminal 4 – Client
cd client
./client 127.0.0.1 8081
<enter username>
```

---

## 10. Quick Test Matrix
| Scenario | Commands |
|----------|----------|
| Create + Read | `CREATE a.txt` → `READ a.txt` |
| Append write | `WRITE a.txt 0` words then `ETIRW` |
| Remap sanity | Concurrent WRITE on different sentences |
| Undo | `UNDO a.txt` |
| Access flow | `ADDACCESS -R a.txt bob` → `INFO a.txt` |
| Request flow | `REQUESTACCESS secret.txt -W` → owner `VIEWREQUESTS` → `APPROVEREQUEST secret.txt user -W` |
| Stream | `STREAM a.txt` |
| Exec | Put shell lines in `run.txt` → `EXEC run.txt` |
| Folder ops | `CREATEFOLDER docs` → `MOVE a.txt docs` → `VIEWFOLDER docs` |
| Checkpoints | `CHECKPOINT a.txt base` → modify → `REVERT a.txt base` |
| Punctuation merge | Add word before `?` delimiter via WRITE append |

---

## 11. Space & Punctuation Policy
* No space inserted before single-character delimiters during sentence rebuild.
* Single space between non-punctuation tokens.
* Append before standalone delimiter token keeps delimiter at end.
* Merging inserted word with previous token if that token ends in delimiter preserves punctuation.

---

## 12. Security & Robustness Notes
* NM ignores SIGPIPE to prevent crash on broken downstream sockets.
* Best-effort replication: client response not blocked by replica latency.
* Backup copy acts as coarse disaster recovery separate from checkpoint timeline.

---

## 13. Constraints & Clarifications
* EXEC runs strictly on NM (not on any SS) – file content executed via `popen`.
* Undo depth = 1 (design choice: minimal memory, clear semantics).
* Unknown flags for VIEW are ignored (typo tolerance) – only `-a`, `-l` recognized.
* Continuous backup retains deleted files’ last content (manual restore only).
* Access request dedup ensures one pending entry per requester/file.

---

## 14. Complexity Summary (Collected)
* CREATE primary pick: O(1)
* Replica alternate: O(S)
* Metadata lookup: O(L) cold / O(1) hot
* WRITE commit remap: O(M) (search across sentences)
* Undo: O(1)
* Access request append: O(R)
* Stream per word: O(1) processing + network latency
* EXEC fetch: O(L) cold / O(1) hot + process I/O streaming

---

## 15. Attribution (Pompy & Puri)
* FSD: Pompy – Internal algorithms (Trie+LRU, sentence remap, locking, replication routing).
* FSD: Puri – User command surface, operational flows, error semantics, human-centric UX (typo-tolerant flags, readable logs).

---

## 16. Final Notes
This README documents every implemented feature, command, algorithm, and unique enhancement present in the current codebase with direct references to implemented behaviors. No forward-looking statements or future plans are included per request.

Happy collaborating! 🛠️


---

## 📁 Project Structure

```
NFS_Project/
├── common/                  # Shared code across all components
│   ├── protocol.h           # Message types, data structures, error codes
│   ├── utils.h/.c           # Logging, parsing, validation utilities
│   └── network.h/.c         # TCP socket operations
│
├── naming_server/           # Naming Server (NM) implementation
│   ├── naming_server.c      # Main entry point
│   ├── nm_init.c            # Initialization & multi-threading
│   ├── nm_storage.c         # File metadata management + Trie
│   ├── nm_client_handler.c  # Client request processing
│   ├── nm_ss_handler.c      # Storage Server communication
│   ├── nm_cache.c           # LRU cache implementation
│   └── Makefile
│
├── storage_server/          # Storage Server (SS) implementation
│   ├── storage_server.c     # Main entry point
│   ├── ss_init.c            # Initialization & NM registration
│   ├── ss_file_ops.c        # File operations (CRUD)
│   ├── ss_write_handler.c   # Complex WRITE logic with locking
│   ├── ss_locking.c         # Sentence-level lock management
│   ├── ss_undo.c            # Undo functionality
│   └── Makefile
│
├── client/                  # Client implementation
│   ├── client.c             # Main entry point
│   ├── client_commands.c    # Command parsing & execution
│   ├── client_nm_comm.c     # NM communication
│   ├── client_ss_comm.c     # Direct SS communication
│   └── Makefile
│
├── data/                    # Runtime data storage
│   ├── nm_metadata/         # NM persistent metadata
│   └── ss_storage/          # SS file storage (ss1/, ss2/, etc.)
│
└── logs/                    # System logs
    ├── nm_logs.txt
    ├── ss_logs.txt
    └── client_logs.txt
```

---

## 🔧 System Architecture

### **1. Naming Server (NM)**

**Role:** Central coordinator managing all system metadata and routing requests.

**Key Components:**

1. **Metadata Store (Trie + HashMap)**
   - Stores: filename, owner, SS location, access control list, file stats
   - Trie for O(m) search where m = filename length
   - HashMap for O(1) direct lookup
   - Example: `wowee.txt` → Owner: user1, SS: ss1, Access: [user1:RW, user2:R]

2. **LRU Cache**
   - Cache capacity: 100 entries
   - Recently accessed files kept in memory
   - O(1) access for cached items
   - Eviction: Least Recently Used policy

3. **Storage Server Registry**
   - Tracks all connected SS instances
   - Stores: SS ID, IP, ports (NM port, client port), file list, status
   - Dynamic registration: SS can join anytime

4. **Client Registry**
   - Active client connections
   - Username mapping for access control

**Request Handling:**

```
Client Request → NM
    ↓
NM checks metadata & permissions
    ↓
Case 1: Direct response (VIEW, INFO, LIST)
    → Send data back to client
    
Case 2: SS info needed (READ, WRITE, STREAM)
    → Return SS IP + port
    → Client connects directly to SS
    
Case 3: SS operation (CREATE, DELETE)
    → Forward to SS
    → Wait for ACK
    → Update metadata
    → Respond to client
    
Case 4: Execute command (EXEC)
    → Get file from SS
    → Execute on NM using popen()
    → Stream output to client
```

**Multi-threading:**
- Main thread: Accept new connections
- Worker threads: Handle client requests (thread pool)
- SS monitor thread: Health checks (optional)

---

### **2. Storage Server (SS)**

**Role:** Physical file storage and direct client communication.

**Key Components:**

1. **File Storage**
   - Files stored in `data/ss_storage/ss{id}/`
   - Each file is plain text
   - Metadata stored separately (JSON/binary)

2. **Sentence Lock Manager**
   - Hash map: `(filename, sentence_idx) → SentenceLock`
   - Each lock has: `locked_by` username, `is_locked` flag, pthread_mutex
   - When WRITE request arrives:
     - Check if sentence is locked
     - If free: acquire lock
     - If locked: return ERR_SENTENCE_LOCKED
   - Released on ETIRW command

3. **Undo Stack**
   - Per-file undo history (1 level)
   - Stores entire file content before last modification
   - On UNDO: restore previous content

4. **Write Handler (Complex Logic)**
   ```
   WRITE filename sentence_idx
   ↓
   1. Load file, parse into sentences
   2. Check sentence_idx validity
   3. Acquire sentence lock (or fail if locked)
   4. Save current content to undo stack
   5. Parse target sentence into words
   6. Enter interactive mode:
      - Receive: <word_idx> <content>
      - Insert content at word_idx
      - Check if content contains delimiter (. ! ?)
      - If delimiter found: split into new sentences
      - Continue until "ETIRW" received
   7. Rebuild sentence array
   8. Write to temp file
   9. Atomic rename (mv temp original)
   10. Release lock
   11. Send ACK
   ```

**Multi-threading:**
- Main thread: Accept NM connections + client connections
- Worker threads: Handle client requests

---

### **3. Client**

**Role:** User interface for file operations.

**Workflow:**
1. Start → Ask username
2. Connect to NM → Send registration (username, IP, ports)
3. Interactive command loop:
   ```
   > VIEW -al
   > READ wowee.txt
   > WRITE mouse.txt 1
     1 Hello
     3 world!
     ETIRW
   > UNDO mouse.txt
   > EXEC script.txt
   ```

**Special Handling:**

- **WRITE**: Interactive mode, keep accepting word updates until ETIRW
- **STREAM**: Receive words one-by-one with 0.1s delay, display continuously
- **EXEC**: Display command output as it arrives

---

## 🚀 Key Algorithms & Optimizations

### **1. Efficient Search - O(log N) Complexity**

**Trie Implementation:**
```c
struct TrieNode {
    TrieNode* children[256];  // ASCII
    FileMetadata* file_data;
    bool is_end_of_word;
};

// Insert: O(m) where m = filename length
void trie_insert(TrieNode* root, char* filename, FileMetadata* data);

// Search: O(m)
FileMetadata* trie_search(TrieNode* root, char* filename);

// Better than linear O(N) search through all files
```

**Why Trie?**
- Prefix search capability
- Auto-complete possible (bonus feature)
- Faster than hash for partial matches
- Memory efficient for common prefixes

**LRU Cache (Bonus Optimization):**
```c
struct LRUCache {
    HashMap* map;           // filename → CacheNode
    CacheNode* head, *tail; // Doubly linked list
    int capacity, size;
};

// O(1) get and put operations
FileMetadata* cache_get(char* filename);
void cache_put(char* filename, FileMetadata* data);
```

---

### **2. Sentence-Level Locking (Fine-Grained Concurrency)**

**Problem:** Multiple users editing same file simultaneously.

**Solution:** Lock individual sentences, not entire file.

```c
// User A writes sentence 0 → sentence 0 locked
// User B can still write sentence 1 → allowed!
// User C tries to write sentence 0 → blocked until A finishes

typedef struct {
    char filename[256];
    int sentence_idx;
    char locked_by[64];
    bool is_locked;
    pthread_mutex_t mutex;
} SentenceLock;

// Hash map: (filename, sentence_idx) → SentenceLock
```

**Benefits:**
- Better concurrency than file-level locking
- Multiple users can edit different parts of file
- Prevents conflicts only where necessary

---

### **3. WRITE Operation - Handling Delimiters**

**Challenge:** User can insert text with sentence delimiters (. ! ?) mid-word.

**Example:**
```
Original: "Hello world"
Command: WRITE file 0
         3 e.g. testing
Result: "Hello world e.g. testing"
        → Split: "Hello world e." "g." " testing"
        → 3 sentences now!
```

**Algorithm:**
```c
1. Parse sentence into word array: ["Hello", "world"]
2. User inserts at word_idx 3: "e.g. testing"
3. Check each character in "e.g. testing":
   - 'e', '.', 'g', '.' → Found delimiters!
4. Split "e.g. testing" by delimiters:
   - "e." (sentence 1)
   - "g." (sentence 2)
   - " testing" (continues in current)
5. Insert into word array at position 3
6. Rebuild sentences with proper splitting
7. Update sentence array globally
```

**Key Point:** All updates within one WRITE session are atomic (single undo unit).

---

### **4. Access Control**

**Model:** Owner-based permissions.

```c
struct FileMetadata {
    char owner[64];
    struct {
        char username[64];
        AccessType access;  // READ=1, WRITE=2
    } access_list[MAX_USERS];
};

// Operations:
ADDACCESS -R file user  → Add READ
ADDACCESS -W file user  → Add WRITE (includes READ)
REMACCESS file user     → Remove all access
```

**Enforcement:**
- NM checks permissions before returning SS info
- SS double-checks (security)
- Owner always has RW access (immutable)

---

### **5. Undo Functionality**

**Requirements:**
- File-specific (not user-specific)
- Last change only (1-level undo)
- User A's change can be undone by User B

**Implementation:**
```c
struct UndoEntry {
    char filename[256];
    char* previous_content;  // Entire file snapshot
    time_t timestamp;
};

// Before any WRITE:
save_to_undo_stack(filename, current_content);

// On UNDO:
restore_from_undo_stack(filename);
```

**Optimization:** Could use delta encoding to save space (bonus).

---

## 📊 Data Flow Examples

### **Example 1: CREATE File**
```
Client                  NM                    SS
  |                      |                     |
  |--CREATE mouse.txt--->|                     |
  |                      |--Select SS (ss1)    |
  |                      |--CREATE mouse.txt-->|
  |                      |                     |--Create empty file
  |                      |<-------ACK----------|
  |                      |--Update metadata    |
  |                      |  (Trie, cache)      |
  |<---ACK: Success------|                     |
```

### **Example 2: WRITE File**
```
Client                  NM                    SS
  |                      |                     |
  |--WRITE mouse.txt 1-->|                     |
  |                      |--Check permissions  |
  |                      |--Search in Trie     |
  |                      |  (O(log N))         |
  |<--SS info: IP:port---|                     |
  |                                            |
  |------------WRITE request------------------>|
  |                                            |--Check lock
  |                                            |--Acquire lock
  |                                            |--Save undo
  |<-----------READY TO RECEIVE----------------|
  |                                            |
  |--1 Hello------------------------------>|  |
  |--3 world!---------------------------->|  |
  |--ETIRW----------------------------------->|
  |                                            |--Apply changes
  |                                            |--Release lock
  |<-----------ACK: Success--------------------|
```

### **Example 3: STREAM File**
```
Client                  NM                    SS
  |                      |                     |
  |--STREAM file.txt---->|                     |
  |<--SS info------------|                     |
  |                                            |
  |------------STREAM request----------------->|
  |<-----------"Hello"-------------------------|
  |  (delay 0.1s)                              |
  |<-----------"world"-------------------------|
  |  (delay 0.1s)                              |
  |<-----------"!"-------------------------|
  |<-----------END_OF_FILE--------------------|
```

---

## 🎁 Bonus Features Implementation

### **1. Hierarchical Folder Structure [10 marks]**

**Data Structure:**
```c
struct FileNode {
    char name[256];
    bool is_folder;
    FileNode* parent;
    FileNode** children;
    int child_count;
    FileMetadata* file_data;  // NULL if folder
};
```

**Commands:**
- `CREATEFOLDER projects` → Create folder
- `MOVE file.txt projects/` → Move file into folder
- `VIEWFOLDER projects/` → List contents
- Paths: `projects/docs/file.txt`

**Implementation:** Tree structure in NM, traverse for path resolution.

#### Physical Layout (Implemented)
Logical folders are now backed by real directories on every alive Storage Server.

Root storage path per SS:
```
storage_server/data/ss_storage/SS<ID>/
```

When you create a folder `projects`, each SS creates:
```
storage_server/data/ss_storage/SS<ID>/projects/
```

Moving a file `report.txt` into `projects/` results in a physical rename:
```
storage_server/data/ss_storage/SS<ID>/projects/report.txt
```

Checkpoint files are stored folder‑locally under a deterministic hierarchy:
```
<folder or root>/checkpoints/<filename>/<tag>.chk
```
Examples:
```
SS1/hello.txt                (root file)
SS1/checkpoints/hello.txt/3.chk
SS1/test/yeye.txt            (inside folder test/)
SS1/test/checkpoints/yeye.txt/2.chk
```

This means reverting / viewing checkpoints requires only filename + tag; the server resolves the correct folder path automatically.

Edge cases handled:
- Nested folder creation creates intermediate directories with `mkdir -p` semantics.
- MOVE updates metadata and performs a physical rename; replicas receive the same MOVE message for consistency.
- If a file is moved after checkpoints exist, its checkpoint directory remains associated with the file’s new folder (future checkpoints go to the new location; existing ones are accessible via updated path resolution).

Current limitation:
- Access request queue is still logical (in-memory) and not yet persisted; planned path: `nm_metadata/access_requests.dat`.


---

### **2. Checkpoints [15 marks]**

**Concept:** Save file state at specific points.

```c
struct Checkpoint {
    char tag[64];            // User-defined label
    char* content_snapshot;  // Full file content
    time_t timestamp;
};

// Per file: array of checkpoints
Checkpoint checkpoints[MAX_CHECKPOINTS];
```

**Commands:**
- `CHECKPOINT file.txt v1.0` → Save snapshot
- `VIEWCHECKPOINT file.txt v1.0` → View saved state
- `REVERT file.txt v1.0` → Restore to checkpoint
- `LISTCHECKPOINTS file.txt` → Show all checkpoints

**Storage:** SS manages checkpoints, stored as `filename.checkpoint.tag`.
Updated (Physical) Storage Format:
```
<file_parent>/checkpoints/<filename>/<tag>.chk
```
Rationale: co-locates temporal versions with the file’s folder, simplifying MOVE semantics and cleanup.

---

### **3. Request Access [5 marks]**

**Workflow:**
```
User2: REQUESTACCESS file.txt -R
       ↓
NM stores request in queue
       ↓
Owner (User1): VIEWREQUESTS
               → Shows: User2 wants READ access to file.txt
       ↓
Owner: APPROVEREQUEST file.txt user2 -R
       ↓
NM updates access list
       ↓
User2 now has READ access
```

**Data Structure:**
```c
struct AccessRequest {
    char filename[256];
    char requester[64];
    AccessType requested_access;
    bool pending;
    time_t request_time;
};
```

---

### **4. Fault Tolerance - Replication [15 marks]**

**Strategy:** Each file replicated on multiple SS.

```c
struct ReplicaInfo {
    char filename[256];
    int primary_ss_id;
    int replica_ss_ids[3];  // Up to 3 replicas
    int replica_count;
};
```

**On CREATE:**
1. Select primary SS (round-robin)
2. Select 2 replica SS
3. Create file on all 3 asynchronously
4. NM doesn't wait for replica ACKs (async)

**On WRITE:**
1. Client writes to primary SS
2. Primary SS asynchronously replicates to replicas
3. No blocking

**On SS Failure:**
1. NM detects via heartbeat timeout
2. Marks SS as down
3. Redirects future requests to replica
4. When SS recovers: sync from replica

**On SS Recovery:**
1. SS reconnects to NM
2. NM sends diff of changes
3. SS pulls latest versions from replicas
4. SS marks itself ready

---

### **5. The Unique Factor [5 marks]**

**Ideas:**
1. **Auto-complete:** Trie enables prefix-based file suggestions
2. **File search by content:** Index words for full-text search
3. **Real-time collaboration:** WebSocket for live updates
4. **Version control:** Git-like branching and merging
5. **Compression:** Store files compressed (gzip)
6. **Encryption:** AES encryption for sensitive files
7. **Quotas:** Per-user storage limits
8. **Audit logs:** Track all file accesses
9. **File sharing links:** Generate public URLs
10. **Conflict resolution:** Merge conflicting edits intelligently







## 📝 Compilation & Execution

### **Build:**
```bash
# Build all components
cd naming_server && make
cd storage_server && make
cd client && make
```

### **Run:**
```bash
# Terminal 1: Start Naming Server
cd naming_server
./naming_server 8080

# Terminal 2: Start Storage Server 1
cd storage_server
./storage_server ss1 <nm_port> <nm_ip> 9001 9002
# Args: <ss_id> <nm_port> <nm_ip> <ss_nm_port> <ss_client_port>

# Terminal 3: Start Storage Server 2
cd storage_server
./storage_server ss2 <nm_port> <nm_ip> 9003 9004

# Terminal 4: Start Client
cd client
./client <nm_ip> <nm_port>

Tip: Run NM on a reachable interface. Start as:

    ./naming_server [port]

If omitted, port defaults to 8080. On other machines, use the NM host’s LAN IP.
# Enter username when prompted
```

---

## 📚 Key Learnings

1. **Distributed Systems:** Coordination between multiple components
2. **Concurrency:** Multi-threading, locking, race conditions
3. **Network Programming:** TCP sockets, client-server architecture
4. **Data Structures:** Tries, hash maps, LRU caches
5. **System Design:** Scalability, fault tolerance, optimization
6. **File Systems:** Metadata management, persistence, atomicity

NOTE:- In the case of WRITE our sentence is 0-based indexing while the words are 1-based indexing 