From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol.

Require Import iris.prelude.options.

(** One slow-path poll by an endpoint whose cached publication is exhausted.
    A successful call copies the current item to [out]. The two comparisons
    implement the C++ [distance != 0 && distance <= Capacity] test. *)
Definition poll_copy (bank slot out : loc) (reader_word modulus capacity : Z) : expr :=
  (let: "word" := !ᵃᶜ #bank in
   let: "distance" := ("word" - #reader_word) `mod` #modulus in
   if: "distance" ≤ #0 then #false
   else if: "distance" ≤ #capacity then
     let: "item" := (let: "slot" := #slot in !"slot") in
     #out <- "item" ;; #true
   else #false)%E.

Section guarded_read.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ}.
  Variables (slot : nat → loc) (item : nat → val).
  Variables (read_token reuse_token : nat → gname).
  Variables (modulus capacity : Z).
  Variables (bank_at : nat → loc) (bank_name : nat → gname).

  Let word (n : nat) : Z := (Z.of_nat n mod modulus)%Z.
  Let ready_at := ready slot item read_token.
  Let retired_at := retired slot item reuse_token.

  (** The writer can remember a target bank after completing an older batch.
      This snapshot may reach the reader through a release on another bank.
      It only contains raw GPS reader state, so the definition is nonrecursive. *)
  Definition poll_floor (i : nat) : vProp Σ :=
    (∃ floor : nat, ⌜(Z.of_nat i - 2 * capacity ≤ Z.of_nat floor)%Z⌝ ∗
        observed_bank (bank_at i) floor (bank_name i))%I.
  Global Instance poll_floor_persistent i : Persistent (poll_floor i) := _.

  Definition publication_certificate (payload : nat → vProp Σ) (i : nat) : vProp Σ :=
    (payload i ∗ poll_floor (S i))%I.
  Global Instance publication_certificate_persistent payload i
      `{!Persistent (payload i)} : Persistent (publication_certificate payload i) := _.

  Definition publication_ticket := publication_certificate ready_at.
  Global Instance publication_ticket_persistent i : Persistent (publication_ticket i) := _.

  (** A nonempty acquired prefix supplies the snapshot for the next exhausted
      poll, even if the reader never looked up any bank while traversing it. *)
  Lemma prefix_carries_next_floor i :
    certified_prefix publication_ticket (S i) -∗ poll_floor (S i).
  Proof.
    iIntros "#Prefix". iDestruct ("Prefix" $! i with "[%]") as "[_ $]". lia.
  Qed.

  (** The caller supplies the right to read this ticket. A failed poll returns
      that right intact, so different ownership schemes can share this guard. *)
  Lemma poll_copy_with (payload : nat → vProp Σ) (keep after : vProp Σ)
      (Hpersistent : ∀ j, Persistent (payload j)) t (last i : nat) v out old tid :
    (0 < capacity)%Z -> (3 * capacity < modulus)%Z ->
    (forall n, (i < n)%nat ->
      {{{ keep ∗ certified_prefix payload n }}}
        (let: "slot" := #(slot i) in !"slot") @ tid; ⊤
      {{{ RET item i; after }}}) ->
    {{{ bank_reader (publication_certificate payload) word (bank_at i) t last v (bank_name i) ∗
        poll_floor i ∗ keep ∗ out ↦ old }}}
      poll_copy (bank_at i) (slot i) out (word i) modulus capacity @ tid; ⊤
    {{{ t' (n : nat) (ok : bool), RET #ok;
        bank_reader (publication_certificate payload) word (bank_at i) t' n #(word n) (bank_name i) ∗
        certified_prefix (publication_certificate payload) n ∗
        (if ok then ⌜observed_available modulus capacity (Z.of_nat n) (Z.of_nat i) ∧
                      (i < n)%nat⌝ ∗ after ∗ out ↦ item i
         else ⌜¬observed_available modulus capacity (Z.of_nat n) (Z.of_nat i)⌝ ∗
              keep ∗ poll_floor i ∗ out ↦ old) }}}.
  Proof using Type.
    iIntros (Hc Hm Hread Φ) "(#Reader & #Snapshot & Keep & Out) Post".
    iDestruct "Snapshot" as (floor Hage) "#Floor".
    iDestruct (recover_bank_reader with "Reader Floor") as (tr vr) "#Current".
    rewrite /poll_copy.
    wp_apply (bank_acquire (publication_certificate payload) word with "Current").
    iIntros (t' n) "(%Hseen & #Reader' & #Prefix)".
    wp_let. wp_op. wp_op. wp_let. wp_op.
    case_bool_decide as Hzero; wp_if.
    - iApply ("Post" $! t' n false). iFrame "Reader' Prefix Keep Out".
      iSplitL ""; last (iExists floor; iFrame "Floor"; done). iPureIntro. unfold observed_available, word in *. lia.
    - wp_op. case_bool_decide as Hcap; wp_if.
      + assert (Havailable : observed_available modulus capacity (Z.of_nat n) (Z.of_nat i)).
        { unfold observed_available, word in *. lia. }
        assert (Hforward : (i < n)%nat).
        { destruct (le_lt_dec n i) as [Hstale | Hfuture]; last done.
          apply (available_iff_forward modulus capacity (Z.of_nat n) (Z.of_nat i)) in Havailable; lia. }
        iAssert (certified_prefix payload n) as "#Ready".
        { iIntros (j Hj). iDestruct ("Prefix" $! j with "[% //]") as "[$ _]". }
        wp_apply (Hread n Hforward with "[$Keep $Ready]").
        iIntros "After". wp_let. wp_write.
        iApply ("Post" $! t' n true). iFrame "Reader' Prefix After Out". done.
      + iApply ("Post" $! t' n false). iFrame "Reader' Prefix Keep Out".
        iSplitL ""; last (iExists floor; iFrame "Floor"; done). iPureIntro. unfold observed_available, word in *. lia.
  Qed.
  (** The reader's last direct observation [last] of this bank can be old.
      The producer-side obligation is to attach a sufficiently recent target
      bank snapshot to each ticket. [BankHistory] proves the corresponding
      age property of the operational history. *)
  Lemma poll_copy_spec t (last i : nat) v out old tid :
    (0 < capacity)%Z -> (3 * capacity < modulus)%Z ->
    {{{ bank_reader publication_ticket word (bank_at i) t last v (bank_name i) ∗
        poll_floor i ∗ (UTok (read_token i) ∗ certified_prefix retired_at i) ∗ out ↦ old }}}
      poll_copy (bank_at i) (slot i) out (word i) modulus capacity @ tid; ⊤
    {{{ t' (n : nat) (ok : bool), RET #ok;
        bank_reader publication_ticket word (bank_at i) t' n #(word n) (bank_name i) ∗
        certified_prefix publication_ticket n ∗
        (if ok then ⌜observed_available modulus capacity (Z.of_nat n) (Z.of_nat i) ∧
                      (i < n)%nat⌝ ∗ certified_prefix retired_at (S i) ∗ out ↦ item i
         else ⌜¬observed_available modulus capacity (Z.of_nat n) (Z.of_nat i)⌝ ∗
              (UTok (read_token i) ∗ certified_prefix retired_at i) ∗ poll_floor i ∗ out ↦ old) }}}.
  Proof.
    intros Hc Hm. apply (poll_copy_with ready_at (UTok (read_token i) ∗ certified_prefix retired_at i)%I
      (certified_prefix retired_at (S i)) _ t last i v out old tid); [done|done|].
    intros n Hforward. iIntros (Φ) "[(T & #Past) #Ready] Post".
    wp_apply (read_cached_and_retire slot item read_token reuse_token i n tid Hforward
              with "[$T $Ready $Past]"). iIntros "Done". by iApply "Post".
  Qed.
End guarded_read.

Section completed_snapshots.
  Context `{!gpsG Σ natProtocol, !atomicG Σ}.
  Variables stride banks capacity : Z.
  Variables (address : Z → loc) (name : Z → gname).
  Let index (i : nat) := bank_index stride banks (Z.of_nat i).
  Let bank_at i := address (index i).
  Let bank_name i := name (index i).

  (** After each complete publish loop, the writer keeps persistent snapshots
      for older tickets. This assertion concerns proof resources only. *)
  Definition completed_observations (start : nat) : vProp Σ :=
    (∀ p : nat, ⌜(p < start)%nat⌝ → ∃ end_ : nat, ⌜(p < end_)%nat⌝ ∗
        observed_bank (bank_at p) end_ (bank_name p))%I.

  Lemma no_completed_observations : ⊢ completed_observations 0.
  Proof. iIntros (p Hp). lia. Qed.

  (** [remember_bank] supplies an observation after the corresponding release
      store. One for each loop iteration suffices for every ticket. *)
  Lemma extend_completed_observations (start count : nat) :
    (0 < stride)%Z → (0 < banks)%Z →
    completed_observations start -∗
    (∀ j : Z, ⌜(0 ≤ j < loop_banks stride banks (Z.of_nat start) (Z.of_nat count))%Z⌝ →
      let k := ((Z.of_nat start / stride + j) mod banks)%Z in
      observed_bank (address k) (start + count)%nat (name k)) -∗
    completed_observations (start + count).
  Proof.
    iIntros (Hs Hb) "Past Batch". iIntros (p Hp).
    destruct (lt_dec p start) as [Hpast | Hnew].
    - by iApply "Past".
    - destruct (batch_covers_slot stride banks (Z.of_nat start) (Z.of_nat count)
                  (Z.of_nat p - Z.of_nat start) Hs Hb ltac:(lia)) as (j & Hj & Hbank).
      replace (Z.of_nat start + (Z.of_nat p - Z.of_nat start))%Z with (Z.of_nat p) in Hbank by lia.
      iExists (start + count)%nat. iSplit; first done.
      iSpecialize ("Batch" $! j with "[% //]").
      by rewrite /bank_at /bank_name /index -Hbank.
  Qed.

  (** Every prospective end within one batch of the completed prefix has a
      recent snapshot at its next poll address. Before the first rotation,
      the initial snapshot can still suffice. *)
  Lemma floor_from_completed (start i : nat) :
    (0 < stride)%Z → (0 < banks)%Z → (stride * banks ≤ capacity)%Z →
    (Z.of_nat i ≤ Z.of_nat start + capacity)%Z →
    completed_observations start -∗ observed_bank (bank_at i) 0 (bank_name i) -∗
    poll_floor capacity bank_at bank_name i.
  Proof.
    iIntros (Hs Hb Hperiod Hbatch) "Past Init".
    destruct (previous_same_bank stride banks (Z.of_nat start) (Z.of_nat i) Hs Hb)
      as (p & Hrange & Hbank).
    destruct (Z_le_gt_dec 0 p) as [Hpositive | Hnegative].
    - set (q := Z.to_nat p). assert (Heq : Z.of_nat q = p) by (apply Z2Nat.id; lia).
      iDestruct ("Past" $! q with "[%]") as (end_ Hlater) "Seen"; first lia.
      assert (E : index q = index i) by (rewrite /index Heq; exact Hbank).
      iExists end_. iSplit; first (iPureIntro; lia).
      by rewrite /bank_at /bank_name -E.
    - iExists 0%nat. iFrame "Init". iPureIntro. lia.
  Qed.
End completed_snapshots.
