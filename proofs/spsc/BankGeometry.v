From Coq Require Import ZArith Lia.

Open Scope Z_scope.

(** Absolute tickets and their unsigned machine representations.  In the
    queue, [stride] and [banks] are powers of two, so the C++ masks select
    the same residues as these definitions. *)
Definition bank_index (stride banks pos : Z) := (pos / stride) mod banks.

Definition loop_banks (stride banks start count : Z) :=
  Z.min ((start mod stride + count + stride - 1) / stride) banks.

Definition observed_available (modulus capacity observed reader : Z) : Prop :=
  0 < (observed mod modulus - reader mod modulus) mod modulus <= capacity.

(** Rust's [end.wrapping_sub(pos).wrapping_sub(1) < capacity]. Both
    subtractions wrap at the counter width. *)
Definition rust_available (modulus capacity end_word pos_word : Z) : bool :=
  let distance := (end_word - pos_word) mod modulus in
  (distance - 1) mod modulus <? capacity.

(** The scalar reader checks the same range with two comparisons. This
    identity holds even for a stale sample, before any coherence argument. *)
Lemma rust_available_eq_range modulus capacity end_word pos_word :
  0 <= capacity < modulus ->
  rust_available modulus capacity end_word pos_word =
    let distance := (end_word - pos_word) mod modulus in
    andb (0 <? distance) (distance <=? capacity).
Proof.
  intros Hcap. unfold rust_available.
  set (d := (end_word - pos_word) mod modulus).
  assert (Hd : 0 <= d < modulus) by (apply Z.mod_pos_bound; lia).
  apply Bool.eq_true_iff_eq. rewrite Bool.andb_true_iff, !Z.ltb_lt, Z.leb_le.
  destruct (Z.eq_dec d 0) as [-> | Hnonzero].
  - replace ((0 - 1) mod modulus) with (modulus - 1)
      by (apply Z.mod_unique with (q := -1); [left; lia | lia]).
    lia.
  - rewrite Z.mod_small by lia. lia.
Qed.

(** An entire bank rotation adds [banks] to the block number.  This holds
    also for negative ghost offsets, used below to reason near initialization. *)
Lemma bank_periodic stride banks pos turns :
  0 < stride -> 0 < banks ->
  bank_index stride banks (pos + turns * (stride * banks)) =
  bank_index stride banks pos.
Proof.
  intros Hs Hb. unfold bank_index.
  replace (turns * (stride * banks)) with ((turns * banks) * stride) by ring.
  rewrite Z.div_add, Z.mod_add by lia. reflexivity.
Qed.

(** Computing the bank from a wrapped Counter and computing it from the
    absolute ticket agree whenever the machine modulus contains whole bank
    rotations. This also covers the one-bank control. *)
Lemma bank_index_wrapped modulus stride banks pos :
  0 < modulus -> 0 < stride -> 0 < banks -> (stride * banks | modulus) ->
  bank_index stride banks (pos mod modulus) = bank_index stride banks pos.
Proof.
  intros Hm Hs Hb [n Hmultiple].
  pose proof (Z.div_mod pos modulus ltac:(lia)) as Hdiv.
  replace pos with ((pos mod modulus) + ((pos / modulus) * n) * (stride * banks))
    at 2 by (rewrite Hmultiple in Hdiv |- *; nia).
  symmetry. now apply bank_periodic.
Qed.

(** [acquire] divides the wrapped ticket by the block size and then masks
    the bank number. A power-of-two rotation fitting the word divides its
    modulus, including when there is a single bank (zero bank bits). *)
Lemma masked_bank_index word_bits block_bits bank_bits pos :
  0 <= block_bits -> 0 <= bank_bits -> block_bits + bank_bits <= word_bits ->
  Z.land ((pos mod 2^word_bits) / 2^block_bits) (2^bank_bits - 1) =
    bank_index (2^block_bits) (2^bank_bits) pos.
Proof.
  intros Hblock Hbank Hword.
  replace (2^bank_bits - 1) with (Z.ones bank_bits) by (rewrite Z.ones_equiv; lia).
  rewrite Z.land_ones by assumption. apply bank_index_wrapped;
    try (apply Z.pow_pos_nonneg; lia).
  exists (2^(word_bits - (block_bits + bank_bits))).
  rewrite <- Z.pow_add_r by lia. rewrite <- Z.pow_add_r by lia. f_equal. lia.
Qed.

(** The exact C++ capacity limit gives the stronger margin used for stale
    observations, because capacity and the unsigned modulus are powers of two. *)
Lemma power_of_two_capacity_margin word_bits capacity_bits :
  0 <= capacity_bits -> 2^capacity_bits <= (2^word_bits - 1) / 2 ->
  3 * 2^capacity_bits < 2^word_bits.
Proof.
  intros Hc Hhalf.
  assert (Hdouble : 2^(capacity_bits + 1) < 2^word_bits).
  { rewrite Z.pow_add_r by lia. change (2^capacity_bits * 2 < 2^word_bits).
    pose proof (Z.div_mod (2^word_bits - 1) 2 ltac:(lia)).
    pose proof (Z.mod_pos_bound (2^word_bits - 1) 2 ltac:(lia)). lia. }
  assert (Hgap : capacity_bits + 2 <= word_bits).
  { destruct (Z_le_gt_dec word_bits (capacity_bits + 1)) as [Hle | ?]; [| lia].
    pose proof (Z.pow_le_mono_r 2 _ _ ltac:(lia) Hle). lia. }
  pose proof (Z.pow_le_mono_r 2 _ _ ltac:(lia) Hgap) as Hquarter.
  rewrite Z.pow_add_r in Hquarter by lia.
  change (2^capacity_bits * 4 <= 2^word_bits) in Hquarter.
  pose proof (Z.pow_pos_nonneg 2 capacity_bits ltac:(lia) Hc). lia.
Qed.

(** C++ initializes the whole batch before its first release store. For every
    slot there is a loop iteration that publishes its full batch end to that
    slot's bank, even if the batch spans more blocks than there are banks. *)
Lemma batch_covers_slot stride banks start count offset :
  0 < stride -> 0 < banks -> 0 <= offset < count ->
  exists i, 0 <= i < loop_banks stride banks start count /\
    (start / stride + i) mod banks = bank_index stride banks (start + offset).
Proof.
  intros Hs Hb Ho. set (relative := (start mod stride + offset) / stride).
  pose proof (Z.mod_pos_bound start stride Hs) as Hstart.
  assert (Hnonneg : 0 <= relative) by (apply Z.div_pos; lia).
  assert (Hfloor : stride * relative <= start mod stride + offset).
  { unfold relative. pose proof (Z.div_mod (start mod stride + offset) stride ltac:(lia)).
    pose proof (Z.mod_pos_bound (start mod stride + offset) stride Hs). lia. }
  assert (Hblocks : relative + 1 <= (start mod stride + count + stride - 1) / stride).
  { apply Z.div_le_lower_bound; [lia | nia]. }
  exists (relative mod banks). split.
  - unfold loop_banks. pose proof (Z.mod_pos_bound relative banks Hb).
    pose proof (Z.mod_le relative banks Hnonneg Hb). lia.
  - rewrite Z.add_mod_idemp_r by lia. unfold bank_index.
    assert (Hsplit : start + offset = (start mod stride + offset) + (start / stride) * stride).
    { pose proof (Z.div_mod start stride ltac:(lia)). nia. }
    rewrite Hsplit, Z.div_add by lia. unfold relative. f_equal. lia.
Qed.

(** Distinct iterations need distinct single-writer permissions. The cap on
    [loop_banks] suffices even for a batch that crosses many rotations. *)
Lemma batch_bank_indices_unique stride banks start count i j :
  0 < banks ->
  0 <= i < loop_banks stride banks start count ->
  0 <= j < loop_banks stride banks start count ->
  (start / stride + i) mod banks = (start / stride + j) mod banks -> i = j.
Proof.
  unfold loop_banks. intros Hb Hi Hj Hsame.
  pose proof (Z.div_mod (start / stride + i) banks ltac:(lia)) as Ei.
  pose proof (Z.div_mod (start / stride + j) banks ltac:(lia)) as Ej.
  destruct (Z.lt_trichotomy ((start / stride + i) / banks) ((start / stride + j) / banks))
    as [Hlt | [Heq | Hgt]]; nia.
Qed.

(** Inside an acquired window, unsigned subtraction gives the exact number
    of readable items, including when the machine end has wrapped to zero. *)
Lemma forward_distance_exact modulus reader end_ :
  0 <= end_ - reader < modulus ->
  (end_ mod modulus - reader mod modulus) mod modulus = end_ - reader.
Proof. intros H. rewrite <- Zminus_mod. now apply Z.mod_small. Qed.

(** The scalar reader can run up to the earlier of its two absolute ends.
    This is the cached limit in [prepare_read], represented as a machine word. *)
Lemma cached_read_limit modulus reader published segment_end :
  0 <= published - reader < modulus -> 0 <= segment_end - reader < modulus ->
  (reader mod modulus + Z.min
    ((published mod modulus - reader mod modulus) mod modulus)
    ((segment_end mod modulus - reader mod modulus) mod modulus)) mod modulus =
  (Z.min published segment_end) mod modulus.
Proof.
  intros Hp Hs. rewrite !forward_distance_exact by assumption.
  rewrite Z.add_mod_idemp_l by lia. f_equal. lia.
Qed.

(** [available] tests the counter after unsigned subtraction. In the relevant
    window, a strictly stale end wraps to a distance larger than capacity. *)
Lemma available_iff_forward modulus capacity observed reader :
  0 < capacity -> 3 * capacity < modulus -> reader - 2 * capacity <= observed ->
  observed <= reader + capacity ->
  (observed_available modulus capacity observed reader <-> reader < observed).
Proof.
  intros Hc Hm Hmin Hmax.
  unfold observed_available.
  rewrite <- Zminus_mod. destruct (Z_le_gt_dec reader observed).
  - rewrite Z.mod_small by lia. lia.
  - replace ((observed - reader) mod modulus) with
      ((observed - reader + modulus) mod modulus).
    + rewrite Z.mod_small by lia. lia.
    + replace (observed - reader + modulus) with (observed - reader + 1 * modulus) by ring.
      now rewrite Z.mod_add by lia.
Qed.

(** Choose a ticket in the last complete bank rotation before [stop], on the
    reader's bank. It may be negative before the first rotation has finished. *)
Lemma previous_same_bank stride banks stop reader :
  0 < stride -> 0 < banks ->
  exists p, stop - stride * banks <= p < stop /\
    bank_index stride banks p = bank_index stride banks reader.
Proof.
  intros Hs Hb. set (period := stride * banks).
  assert (Hp : 0 < period) by (unfold period; nia).
  set (turns := (stop - 1 - reader) / period).
  exists (reader + turns * period). split.
  - pose proof (Z.div_mod (stop - 1 - reader) period ltac:(lia)).
    pose proof (Z.mod_pos_bound (stop - 1 - reader) period Hp).
    change (stop - period <= reader + turns * period < stop).
    unfold turns. nia.
  - now apply bank_periodic.
Qed.

(** [start] is the start of the batch whose release justified the reader's
    cached prefix, or zero at initialization. The last hypothesis is precisely
    the coherence obligation: all completed writes of same-bank slots below
    [start] precede the read-from publication in that bank's history. *)
Lemma bank_available_iff_forward modulus capacity stride banks start reader observed :
  0 < stride -> 0 < banks -> stride * banks <= capacity ->
  3 * capacity < modulus -> reader <= start + capacity -> 0 <= observed ->
  observed <= reader + capacity ->
  (forall p, 0 <= p < start ->
     bank_index stride banks p = bank_index stride banks reader -> p < observed) ->
  (observed_available modulus capacity observed reader <-> reader < observed).
Proof.
  intros Hs Hb Hcycle Hmod Hpos Hinit Hlead Hprior.
  destruct (previous_same_bank stride banks start reader Hs Hb)
    as (p & Hp & Hbank).
  apply available_iff_forward; [nia | exact Hmod | | exact Hlead].
  destruct (Z_le_gt_dec 0 p); [specialize (Hprior p ltac:(lia) Hbank) |]; lia.
Qed.

(** A numerically valid gap by itself certifies nothing about an old
    incarnation: just after 8-bit wrap, an end from 255 tickets ago appears to
    certify the next slot. The coherence hypothesis excludes this case. *)
Example ancient_end_aliases_one_slot :
  observed_available 256 8 1 256 /\ ~ (256 < 1).
Proof. unfold observed_available. vm_compute. intuition congruence. Qed.
