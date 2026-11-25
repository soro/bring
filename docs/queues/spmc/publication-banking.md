# Banking publication cursors in the SPMC broadcast queue

The question is whether readers can discover newly published records while
touching the writer's active cache line less often. The two-tier baseline already
avoids shared cursor loads while a reader has an acquired range left. On
refill it first loads the last completed block end (coarse), then the exact
tail (fine) if the coarse end gives it nothing. The writer updates the exact
tail on every publication and the coarse end when it crosses a block boundary.
A reader close to the writer can therefore touch both lines repeatedly.
[Current queue and costs](README.md#expected-costs-and-tradeoffs)

## Choosing a bank

Let `B` be the number of consecutive records assigned to one bank and `K` the
number of banks, both powers of two. For logical record `p`, the bank index is
`(p / B) & (K - 1)`. A writer publishing that record and a reader looking for
it can compute the address independently. Each bank holds a logical end
position on its own cache line. The payload remains a single flat array.

For example, with eight banks of width eight, records 0–7 use bank 0, records
8–15 use bank 1, and records 64–71 reuse bank 0. If the next read and write
positions differ by one record, they map to the same bank at seven of the
eight offsets in a block. A gap of eight records gives adjacent banks at every
offset. A gap of 64 maps to the same bank again. These are address
relationships. Actual coherence traffic also depends on how often a reader
refills and whether it still caches a previously visited line. Subscribers at
different distances can be accessing different banks at the same instant.

The fixed-size SPSC queue already uses this mapping. The size-weighted SPMC
byte buffer uses the same principle within each segment. The MPMC's two banks
of completion masks preserve adjacent lap generations, and its claim cursor
pairs rotate when an epoch exhausts its tickets. The banked broadcast queues take
its bank index directly from each endpoint's position. [Banked SPSC
publication](../../../cpp/include/bring/queues/spsc/banked_spsc_queue.hpp) ·
[Broadcast byte-buffer banks](../../buffers/spmc/README.md#size-weighted-banking) ·
[MPMC completion and rotation](../mpmc/README.md)

## Publication layouts

The baseline keeps one global exact tail and one global coarse end.
`BankedCoarseSpmcBroadcastQueue` keeps the fine tail global and distributes
the coarse ends. `BankedSpmcBroadcastQueue` banks both tiers. Its eight coarse
lines sit together, followed by eight fine lines. Looking up the fine partner
uses the same bank number. A coarse hit avoids touching the fine line.
Neither variant stores a bank pointer in the reader. [C++ API and storage
sizes](README.md#api-and-storage)

Bank width and coarse stride have different jobs. For width 16 and stride
eight, the writer publishes coarse ends 8 and 16 to bank 0, and 24 and 32
to bank 1. For an exclusive checkpoint end `e`, its bank belongs to record
`e - 1`. A reader at position 16 has record 16 as its next unread item, so it
checks bank 1. Reading a later end from a reused bank can grant a longer run
than one bank width. Each subscriber keeps that whole grant and transfers
segment pins as it consumes the range.

The same mapping can shorten a grant. With scalar writes on the first lap,
suppose the producer has published through exclusive end 80 and the next
unread position is 16. The baseline's coarse cursor can grant all 64 waiting
records. With sixteen-record banks, bank 1 was last updated at end 32 and
grants 16 records. The banks allow the producer and reader to use different
lines in this situation, at the cost of further refills to consume the backlog.

## Visibility, registration and wrap

- **Scalar publication.** The writer initializes the record, release-stores
  its exclusive end to the exact cursor, and publishes a coarse end on a
  checkpoint. A final write in a partial block is immediately discoverable
  through the exact tier, including when the writer goes idle.
- **Batches.** The writer initializes the whole accepted prefix first. Fully
  banked publication stamps the exact end in every distinct fine bank touched.
  Both variants update every distinct coarse bank whose checkpoint the batch
  crossed. A large batch can visit the same bank more than once. Publishing
  the furthest completed checkpoint grants a valid prefix.
- **Subscription.** The joining reader pins the open segment before acquiring
  a tail. The two queues with a global fine cursor can read it once. In the
  fully banked queue the reader scans the fine cursors, measuring each end
  relative to the pinned segment's start. It selects the furthest end in the
  allowed window, including the segment start if it has just opened. Every
  candidate past the start records a completed scalar write or initialized
  batch prefix. While the pin is held, the writer can advance only within one
  ring capacity of that origin. A concurrent write can fall on either side of
  the subscription. Registration then transfers its pin to cover the snapshot
  using the regular handoff protocol.
- **Reuse and wrap.** Bank width and count are powers of two. The width spans
  at least one coarse stride and a full bank rotation fits in the ring.
  Updating all affected banks, including for batches, bounds the age of their
  cursor values. Acquiring a newly opened segment orders a subscriber after
  publications preceding that opening. Unsigned forward distances distinguish
  an old bank end behind the pinned window from an available end ahead of the
  reader even across counter wrap. An existing reader advances only from an
  acquired end and holds its segment pin throughout a borrow.
  [Admission and reclamation invariants](README.md#admission-and-reclamation-invariants)

## Measurements

The one-subscriber checksum diagnostic for the two-tier baseline measured a
median of 3.6 records per successful refresh with the native reader and 176 with
twelve reader NOPs. The exact tier supplied 74% and 1.8% of delivered records
in those respective runs. The diagnostic counters affected the paced
throughput. Hardware sampling found data from another core's cache in 98 of
226 sampled fine loads and 43 of 252 sampled coarse loads in the native
reader. These measurements cover the reader catching the writer. A writer
waiting for a full ring polls reclamation metadata in all three designs.

The four-queue comparison uses eight banks, sixteen records per bank, coarse
stride eight, and four reclamation segments. With a single eight-word checksum
reader, the two-tier baseline, banked coarse and banked pairs delivered 58.4,
56.0 and 51.8 million records/s respectively. Adding sixteen reader NOPs put
banked pairs ahead of the baseline in seven of eight rounds. At twelve NOPs
it won one of eight. All three sustained about 296 million records/s with
two useful digest rounds and zero NOPs. These results favor keeping the
two-tier queue as the default for this geometry. The workloads, raw timings,
paired results and assembly are in the benchmark repository under
`docs/results/2026-11-24-banked-broadcast/`. The earlier publication-tier
diagnostic is under `docs/results/2026-11-24-useful-reader/`.
