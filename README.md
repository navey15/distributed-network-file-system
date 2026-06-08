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

```text
.
├── Makefile
├── README.md
├── common/                       # Shared protocol, utils, networking
├── naming_server/                # NM (metadata, routing, replication control, execution)
├── storage_server/               # SS (CRUD, WRITE engine, locks, undo, checkpoints, backups)
├── client/                       # Interactive CLI client
└── logs/                         # System runtime logs
```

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
1. Trie: 256 child pointers per node (ASCII). Lookup cost O(L) where L = filename length.
2. Hash+LRU Cache: Hash table (power-of-two bucket sizing ≥ 2× capacity) + doubly linked list – `cache_get` and `cache_put` are expected O(1). Promotes hot entries to front, evicts tail when full.

### 4.2 Storage Server Selection
On CREATE:
* Primary selection: round-robin pointer (static `last_selected`) – O(1).
* Replica selection: `replicas_pick_alternate(primary)` scans SS registry until first alive non-primary – O(S) worst-case.
On READ / WRITE routing:
* Returns primary if alive (O(1)); else linear scan across replica IDs – O(R).

### 4.3 Sentence-Level Concurrency & Remap
During WRITE:
* Acquire sentence lock `(filename, sentence_idx)`.
* Interactive inserts mutate word array; punctuation-aware merging rules apply.
* On commit (`ETIRW`): re-read latest file under file-level commit mutex, remap target index using exact matches or anchors to prevent stale overwrites.

### 4.4 Undo (Single-Level)
* Per-file last content snapshot stored before commit.
* `UNDO <file>` restores previous full content regardless of author. Consumed after use.

### 4.5 Continuous Backup Mirroring
* Every CREATE initializes empty backup file.
* Every WRITE commit / UNDO / REVERT / replication write updates backup copy path mirroring original folder structure.

### 4.6 Checkpoints (Folder-Scoped)
* Path: `<parent>/checkpoints/<filename>/<tag>.chk`.
* Distinct from backup (static snapshot vs always-current mirror).

---

## 5. Implemented Commands (FSD: Puri)

### 5.1 VIEW
* **Purpose:** List files accessible to user; flags `-a` (all files), `-l` (detailed), `-al` (combined). Unknown flags ignored (typo resilience).
* **Example Usage:**
  ```bash
  > VIEW -al
  > VIEW -g    # treated as plain VIEW
  ```

### 5.2 READ <filename>
* **Purpose:** Fetch entire file content.
* **Flow:** NM metadata lookup → SS routing → direct SS read.
* **Example Usage:**
  ```bash
  > READ doc.txt
  ```

### 5.3 CREATE <filename>
* **Purpose:** Create empty file on selected primary + best-effort replica.
* **Flow:** NM round-robin pick → send to SS → early ACK to client → async replica.
* **Example Usage:**
  ```bash
  > CREATE report.txt
  ```

### 5.4 WRITE <filename> <sentence_number>
* **Purpose:** Interactive sentence editing with word-level insertion, punctuation merging, dynamic sentence splitting.
* **Important Note on Indexing:** The `sentence_number` relies on **0-based indexing**, while the word insertions rely on **1-based indexing**. 
* **Rules:** Append allowed only if last existing sentence ends with delimiter. Word index must be `1..current_length+1`.
* **Example Usage:**
  ```bash
  > WRITE notes.txt 1
  2 inserted
  5 ending?
  ETIRW
  ```

### 5.5 UNDO <filename>
* **Purpose:** Reverts last committed change (single level only). Different user may trigger. Fails if no history.
* **Example Usage:**
  ```bash
  > UNDO notes.txt
  ```

### 5.6 INFO <filename>
* **Purpose:** Displays owner, size, word count, char count, timestamps, last accessed user, access list. Lazy refresh may populate counts if zero.
* **Example Usage:**
  ```bash
  > INFO notes.txt
  ```

### 5.7 DELETE <filename>
* **Purpose:** Owner-only removal. Backup copy retained. Metadata and access entries removed.
* **Example Usage:**
  ```bash
  > DELETE old.txt
  ```

### 5.8 STREAM <filename>
* **Purpose:** Word-by-word (0.1s delay) streaming from SS. NM supplies SS routing. 
* **Example Usage:**
  ```bash
  > STREAM story.txt
  ```

### 5.9 LIST
* **Purpose:** List all users (persistent union) registered historically.
* **Example Usage:**
  ```bash
  > LIST
  ```

### 5.10 ADDACCESS / REMACCESS
* **Purpose:** Grant / remove access (owner only).
* **Example Usage:**
  ```bash
  > ADDACCESS -R report.txt alice
  > ADDACCESS -W report.txt bob
  > REMACCESS report.txt charlie
  ```

### 5.11 REQUESTACCESS / VIEWREQUESTS / APPROVEREQUEST
* **Flow:** Duplicate pending request auto-rejected. O(R) linear scan for dedup.
* **Example Usage:**
  ```bash
  > REQUESTACCESS secret.txt -W
  > VIEWREQUESTS
  > APPROVEREQUEST secret.txt bob -W
  ```

### 5.12 EXEC <filename>
* **Purpose:** Executes file content as shell commands ON THE NAMING SERVER. Output streamed via `MSG_EXEC_OUTPUT` messages.
* **Example Usage:**
  ```bash
  > EXEC script.txt
  ```

### 5.13 CREATEFOLDER / MOVE / VIEWFOLDER
* **Purpose:** Folder physical directories on each SS. MOVE performs physical rename and metadata update.
* **Example Usage:**
  ```bash
  > CREATEFOLDER docs
  > MOVE notes.txt docs
  > VIEWFOLDER docs
  ```

### 5.14 CHECKPOINT / VIEWCHECKPOINT / REVERT / LISTCHECKPOINTS
* **Purpose:** Store snapshots in folder-local structure. Revert updates metadata + backup mirror.
* **Example Usage:**
  ```bash
  > CHECKPOINT story.txt intro
  > LISTCHECKPOINTS story.txt
  > REVERT story.txt intro
  ```

---

## 6. Unique Features & Optimizations
1. Content-based sentence remap during WRITE commit avoids stale overwrite.
2. Punctuation-aware merging (append before delimiter; merge word with trailing delimiter token).
3. Continuous backup mirroring on every mutation surviving deletions.
4. Early ACK latency optimization (CREATE/WRITE acknowledge before replica/metadata completion).
5. EXEC specialized fetch (`MSG_EXEC_READ_REQUEST`) for accurate semantic logging.
6. Lazy metadata refresh on VIEW -l for zeroed word/char counts.
7. Duplicate access request rejection (per (file, requester) pending).
8. Flag typo tolerance (`VIEW -g` → treated as VIEW).
9. Folder-local checkpoint hierarchy enabling MOVE stability.

---

## 7. Advanced Features Implementation

### 1. Hierarchical Folder Structure
* **Implementation:** Tree structure in NM, traverse for path resolution. Logical folders are backed by real directories on every alive Storage Server. Nested folder creation creates intermediate directories with `mkdir -p` semantics.

### 2. Checkpoints
* **Implementation:** SS manages checkpoints, stored locally alongside the folder context: `<file_parent>/checkpoints/<filename>/<tag>.chk`. This co-locates temporal versions with the file’s folder, simplifying MOVE semantics.

### 3. Request Access
* **Implementation:** NM stores requests in a queue. Duplicate requests are handled gracefully.

### 4. Fault Tolerance - Replication
* **Strategy:** Each file replicated on multiple SS asynchronously. If an SS goes down, NM redirects to replicas. Upon recovery, SS syncs from replicas.

### 5. The Unique Factor
* Trie enables prefix-based file suggestions and highly optimized O(log N) lookup capabilities.

---

## 8. Build & Run

### 8.1 Compile
```bash
make clean && make -j
```

### 8.2 Launch Sequence (Example)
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

## 9. Key Learnings
1. **Distributed Systems:** Coordination between multiple components
2. **Concurrency:** Multi-threading, locking, race conditions
3. **Network Programming:** TCP sockets, client-server architecture
4. **Data Structures:** Tries, hash maps, LRU caches
5. **System Design:** Scalability, fault tolerance, optimization

---

## 10. Attribution (Pompy & Puri)
* **FSD: Pompy** – Internal algorithms (Trie+LRU, sentence remap, locking, replication routing).
* **FSD: Puri** – User command surface, operational flows, error semantics, human-centric UX (typo-tolerant flags, readable logs).