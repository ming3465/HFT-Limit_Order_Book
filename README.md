# HFT-LOB

A C++ limit order book with AVL-balanced price levels, FIFO matching, LOBSTER replay, and per-symbol sharded benchmarks.


## Project layout

```
Limit_Order_Book/   Book, Limit, Order (the core)
Generate_Book/      Synthetic order-flow generator (Poisson-ish)
Fetch_Lobster_data/ LOBSTER CSV reader + replay
Kafka/              Kafka pipeline: feed, matching engine, trade reader
src/main.cpp        lob_smoke entrypoint
bench/bench_main.cpp lob_bench entrypoint
src/BST.cpp,        standalone learning files, not part of any target
src/double_linked_list.cpp
```
**Verified: 20,000,000 resting orders in ~2.1 GB RSS (~110 B/order), 1.84 M ops/sec single-threaded populate, ~7 M ops/sec aggregate across 4 sharded books.**
```cpp
Order
    int idNumber;
    bool buyOrSell; // true -> buy, false -> sell
    int shares;
    int limit;
    long long entryTime;
    long long eventTime;
    Order *nextOrder;
    Order *prevOrder;
    Limit *parentLimit;

Limit  // representing a single limit price
    int limitPrice;
    int size;
    int totalVolume;
    Limit *parent;
    Limit *leftChild;
    Limit *rightChild;
    Order *headOrder;
    Order *tailOrder;

Book
    Limit *buyTree;
    Limit *sellTree;
    Limit *lowestSell;
    Limit *highestBuy;
```

The idea is to have a binary tree of Limit objects sorted by limitPrice, each of which is itself a doubly linked list of Order objects. Each side of the book, the buy Limits and the sell Limits, should be in separate trees so that the inside of the book corresponds to the end and beginning of the buy Limit tree and sell Limit tree, respectively.  Each order is also an entry in a map keyed off idNumber, and each Limit is also an entry in a map keyed off limitPrice.

A variation on this structure is to store the Limits in a sparse array instead of a tree. This will give O(1) always for add operations, but at the cost of making deletion/execution of the last order at the inside limit O(M) as Book.lowestSell/highestBuy have to be updated (for a non-sparse book you will usually get much better than O(M) though). If you store the Limits in a sparse array and linked together in a list then adds become O(log M) again while deletes/executions stay O(1). These are all good implementations; which one is best depends mainly on the sparsity of the book (sparsity being the average distance in cents between limits that have volume, which is generally positively correlated with the instrument price).

With this implementation the operation to be noted is as below : 
```cpp
Add – O(log M) for the first order at a limit, O(1) for all others
Cancel – O(1)
Execute – O(1)
GetVolumeAtLimit – O(1)
GetBestBid/Offer – O(1)
```
where M is the number of price Limits (generally << N the number of orders). AVL tree should be used because the nature of markets is such that orders will be being removed from one side of the tree as they’re being added to the other they need to keep self-balancing the price limit. 

Goal :

To give some idea of the data volumes, the Nasdaq TotalView ITCH feed, which is every event in every instrument traded on the Nasdaq, can have data rates of 20+ gigabytes/day with spikes of 3 megabytes/second or more. The individual messages average about 20 bytes each so this means handling 100,000-200,000 messages per second during high volume periods.

---

## Build

CMake (MSYS2 UCRT64 GCC, Ninja generator):

```powershell
cmake --preset Ninja-UCRT64
cmake --build out/build/Ninja-UCRT64
```

Produces three executables under `out/build/Ninja-UCRT64/`:
- `lob_smoke.exe` — deterministic correctness asserts
- `lob_bench.exe` — capacity + throughput benchmark
- `Limit-Order-Book-Simulator.exe` — alias of `lob_smoke` (kept for the legacy target name)

## Testing

### 1. Correctness (run this first, always)

```powershell
out/build/Ninja-UCRT64/lob_smoke.exe
```

Exercises crossing-spread trades, edge fixup on cancel, empty-level removal, and a 1024-order AVL stress test (sequential ascending prices then sequential cancels — would chain a plain BST). Ends with `all asserts passed` on success; aborts with non-zero exit on any `assert()` failure.

Or via CTest:

```powershell
ctest --test-dir out/build/Ninja-UCRT64 --output-on-failure
```

### 2. Capacity (the 20M-order claim)

`lob_bench` takes three positional arguments:

```
lob_bench.exe <populate_count> <stream_count> <threads>
```

| Argument | Meaning |
|---|---|
| `<populate_count>` | Number of resting orders to seed before any churn |
| `<stream_count>` | Number of mixed messages (40 % cancel / 10 % execute / 50 % add) streamed on top — set to `0` for a pure capacity test |
| `<threads>` | Number of independent `Book` instances run in parallel (per-symbol sharding) |

Capacity run — 20 M resting orders, no churn, single thread:



### 3. Throughput + sharding

Single-threaded mixed flow (add/cancel/execute):

```powershell
out/build/Ninja-UCRT64/lob_bench.exe 1000000 1000000 1
#                                    <pop>   <str>   <thr>
```

Multi-threaded sharded (one independent `Book` per thread):

```powershell
out/build/Ninja-UCRT64/lob_bench.exe 1000000 1000000 4
#                                    <pop>   <str>   <thr>
```



## Kafka pipeline

Runs the same `Book` as a service: orders arrive on one Kafka topic and trades leave on another. If the engine crashes, it rebuilds its books from Kafka and every trade is still published exactly once.

```mermaid
flowchart LR
  csv[LOBSTER files] --> feed[lob_feed]
  feed -->|key = symbol| orders[(orders topic)]
  orders --> engine[lob_engine<br/>one Book per symbol]
  engine -->|trades and input offset<br/>in one transaction| trades[(trades topic)]
  trades --> reader[lob_trades]
```

Kafka sits around the matching path, not inside it. The `lob_bench` figures measure the book alone and say nothing about end-to-end speed through Kafka.

### Run it

You need Docker and librdkafka (`pacman -S mingw-w64-ucrt-x86_64-librdkafka mingw-w64-ucrt-x86_64-pkgconf` on MSYS2, `apt install librdkafka-dev pkg-config` on Ubuntu 24.04).

1. Start Kafka and create the topics:

   ```bash
   docker compose up -d --wait kafka
   docker compose run --rm topics
   ```

2. Build with Kafka turned on:

   ```bash
   cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DLOB_KAFKA=ON
   cmake --build build
   ```

3. Unzip a sample from `DatasetZipped/`, then run each command in its own terminal:

   ```bash
   build/lob_engine
   build/lob_trades
   build/lob_feed --rate 1000 AAPL=path/to/AAPL_..._message_50.csv
   ```

To start over, run `docker compose down -v` and repeat step 1.

### How recovery works

1. The engine publishes a batch of trades and commits its input offset in a single Kafka transaction. Either both happen or neither does.
2. So the committed offset marks exactly which orders already produced their trades.
3. On restart, the engine replays orders below that offset without publishing, which rebuilds the books. It then resumes publishing from the next order.

This relies on matching being deterministic. Trades carry the feed's timestamps, never the engine's clock, and each one is identified by symbol, order sequence and fill number.

Other choices:

- **Partitioning:** the symbol is the message key, so each symbol's orders stay in sequence. Several engines can run at once with different `--instance` names, and each partition belongs to one of them.
- **Re-sent orders:** each order has a per-symbol sequence number, and the engine ignores any it has already applied. Sending a file twice changes nothing.
- **Failures:** if a commit fails, the engine exits instead of guessing. Restarting it runs the normal recovery.

### Tests

`ctest` runs the engine tests without Kafka. The crash test needs a broker with empty topics. It kills the engine five times with `SIGKILL` while orders arrive, then compares the trades with an uninterrupted run:

```bash
Kafka/crash_test.sh build AAPL=path/to/AAPL_..._message_50.csv
```

GitHub Actions runs both, the crash test against a real Kafka broker.

### Known limitations

- **Recovery time grows with history.** Every restart replays the topic from the start. A production system would save snapshots of the books and replay only what follows.
- **The orders topic must keep everything.** It is created with unlimited retention. If early messages are missing, the engine refuses to start.
- **Transactions add latency.** Trades become visible only after their batch commits, which takes tens of milliseconds, not microseconds.
- **One replay per topic.** Sequence numbers restart at 1 for each file, so a different file for the same symbol needs fresh topics.
- **Partial cancels are treated as full cancels,** as in `lob_replay`, so the book drifts from the real market.

## References

[How to Build a Fast Limit Order Book - wkselph](https://web.archive.org/web/20110219163448/http://howtohft.wordpress.com/2011/02/15/how-to-build-a-fast-limit-order-book/)

[Millions of Orders per Second Matching Engine Testing - Alex Zus](https://habr.com/en/articles/581170/)

