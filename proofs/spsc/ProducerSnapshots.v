From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol GuardedRead.
Require Import iris.prelude.options.

Section producer.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variables (certificate : nat → vProp Σ) (encode : nat → Z).
  Context {cert_persistent : ∀ i, Persistent (certificate i)}.
  Local Existing Instance cert_persistent.

  Definition written_banks (targets : list (loc * gname)) (end_ : nat) : vProp Σ :=
    ([∗ list] p ∈ targets, ∃ t,
        bank_writer certificate encode p.1 t end_ #(encode end_) p.2)%I.

  Lemma remember_written_banks targets end_ :
    written_banks targets end_ -∗
    ∀ p : loc * gname, ⌜p ∈ targets⌝ → observed_bank p.1 end_ p.2.
  Proof.
    iIntros "Writers" (p Hp).
    iDestruct (big_sepL_elem_of with "Writers") as (t) "W"; first exact Hp.
    by iApply (remember_bank certificate encode with "W").
  Qed.

  Variables (stride banks : Z) (address : Z → loc) (name : Z → gname).

  (** The loop visits k = (first_block + j) % banks, for 0 <= j < iterations. *)
  Definition target_at (start : nat) (j : Z) : loc * gname :=
    let k := ((Z.of_nat start / stride + j) mod banks)%Z in (address k, name k).

  Definition batch_targets (start count : nat) : list (loc * gname) :=
    map (λ j : nat, target_at start (Z.of_nat j))
        (seq 0 (Z.to_nat (loop_banks stride banks (Z.of_nat start) (Z.of_nat count)))).

  Lemma target_at_in_batch (start count : nat) (j : Z) :
    (0 ≤ j < loop_banks stride banks (Z.of_nat start) (Z.of_nat count))%Z →
    target_at start j ∈ batch_targets start count.
  Proof.
    intros Hj. apply elem_of_list_In, in_map_iff. exists (Z.to_nat j).
    split; first (rewrite Z2Nat.id; [reflexivity|lia]).
    apply in_seq. lia.
  Qed.

  (** A completed loop leaves each writer usable for its next store. It also
      supplies exactly the indexed observations used to advance the history
      of completed batches, without another load from any bank. *)
  Lemma publish_batch_with_snapshots (start count : nat) tid :
    let targets := batch_targets start count in
    let end_ := (start + count)%nat in
    {{{ certified_prefix certificate end_ ∗
        ([∗ list] p ∈ targets, ∃ t (old : nat) v,
          ⌜(old ≤ end_)%nat⌝ ∗ bank_writer certificate encode p.1 t old v p.2) }}}
      publish_banks (map fst targets) (encode end_) @ tid; ⊤
    {{{ RET #☠; written_banks targets end_ ∗
        ∀ j : Z, ⌜(0 ≤ j < loop_banks stride banks (Z.of_nat start) (Z.of_nat count))%Z⌝ →
        let k := ((Z.of_nat start / stride + j) mod banks)%Z in
        observed_bank (address k) end_ (name k) }}}.
  Proof.
    intros targets end_. iIntros (Φ) "Pre Post".
    wp_apply (publish_banks_spec certificate encode targets end_ tid with "Pre").
    iIntros "Writers".
    iDestruct (remember_written_banks targets end_ with "Writers") as "#Seen".
    iApply "Post". iFrame "Writers". iIntros (j Hj).
    iApply ("Seen" $! (target_at start j)). iPureIntro. by apply target_at_in_batch.
  Qed.
End producer.

Section prepared_batch.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variables (stride banks capacity modulus : Z) (address : Z → loc) (name : Z → gname).
  Variable payload : nat → vProp Σ.
  Context {payload_persistent : ∀ i, Persistent (payload i)}.
  Local Existing Instance payload_persistent.
  Let encode (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let index (i : nat) := bank_index stride banks (Z.of_nat i).
  Let bank_at i := address (index i).
  Let bank_name i := name (index i).
  Let ticket := publication_certificate capacity bank_at bank_name payload.
  Let completed := completed_observations stride banks address name.

  (** Before the first release, every newly staged ticket is paired with the
      historical bank observation for the following poll position. Thus an
      early reader of this batch already has both resources. Only after the
      final store do we extend the writer's completed-batch history. *)
  Lemma publish_prepared_with (start count : nat) tid :
    (0 < stride)%Z → (0 < banks)%Z → (stride * banks ≤ capacity)%Z →
    (Z.of_nat count ≤ capacity)%Z →
    let targets := batch_targets stride banks address name start count in
    let end_ := (start + count)%nat in
    {{{ completed start ∗
        (∀ i : nat, observed_bank (bank_at i) 0 (bank_name i)) ∗
        certified_prefix payload end_ ∗ certified_prefix ticket start ∗
        ([∗ list] p ∈ targets, ∃ t (old : nat) v,
          ⌜(old ≤ end_)%nat⌝ ∗ bank_writer ticket encode p.1 t old v p.2) }}}
      publish_banks (map fst targets) (encode end_) @ tid; ⊤
    {{{ RET #☠; written_banks ticket encode targets end_ ∗
        completed end_ ∗ certified_prefix ticket end_ }}}.
  Proof.
    intros Hs Hb Hcycle Hsize targets end_.
    iIntros (Φ) "(#Past & #Init & #Ready & #Old & Writers) Post".
    iAssert (certified_prefix ticket end_) as "#New".
    { iIntros (j Hj). destruct (lt_dec j start) as [Hprev|Hfresh]; first by iApply "Old".
      iSplit; first by iApply "Ready".
      iApply (floor_from_completed stride banks capacity address name start (S j)
                with "Past"); [done|done|done|unfold end_ in Hj; lia|].
      by iApply "Init". }
    wp_apply (publish_batch_with_snapshots ticket encode stride banks address name
               start count tid with "[$New $Writers]").
    iIntros "[W #Snapshots]". iApply "Post". iFrame "W New".
    by iApply (extend_completed_observations stride banks address name start count
               with "Past Snapshots").
  Qed.
End prepared_batch.

(** The statically indexed escrow scheme is one instance of the publication rule. *)
Section ticket_batch.
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ}.
  Variables (stride banks capacity modulus : Z) (address : Z → loc) (name : Z → gname).
  Variables (slot : nat → loc) (item : nat → val) (read_token : nat → gname).
  Let encode (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let index (i : nat) := bank_index stride banks (Z.of_nat i).
  Let bank_at i := address (index i).
  Let bank_name i := name (index i).
  Let ticket := publication_ticket slot item read_token capacity bank_at bank_name.
  Let completed := completed_observations stride banks address name.

  Lemma publish_prepared_batch (start count : nat) tid :
    (0 < stride)%Z → (0 < banks)%Z → (stride * banks ≤ capacity)%Z →
    (Z.of_nat count ≤ capacity)%Z →
    let targets := batch_targets stride banks address name start count in
    let end_ := (start + count)%nat in
    {{{ completed start ∗
        (∀ i : nat, observed_bank (bank_at i) 0 (bank_name i)) ∗
        certified_prefix (ready slot item read_token) end_ ∗ certified_prefix ticket start ∗
        ([∗ list] p ∈ targets, ∃ t (old : nat) v,
          ⌜(old ≤ end_)%nat⌝ ∗ bank_writer ticket encode p.1 t old v p.2) }}}
      publish_banks (map fst targets) (encode end_) @ tid; ⊤
    {{{ RET #☠; written_banks ticket encode targets end_ ∗
        completed end_ ∗ certified_prefix ticket end_ }}}.
  Proof. apply publish_prepared_with; apply _. Qed.
End ticket_batch.
