From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankProtocol TicketSupply.
Require Import iris.prelude.options.

Definition ring_slot (base : loc) (capacity ticket : nat) :=
  base >> (ticket mod capacity)%nat.

Lemma ring_slot_previous base capacity pos :
  (0 < capacity <= pos)%nat ->
  ring_slot base capacity (pos - capacity) = ring_slot base capacity pos.
Proof.
  intros H. unfold ring_slot. replace pos with ((pos - capacity) + 1 * capacity)%nat at 2 by lia.
  rewrite Nat.mod_add; [reflexivity|lia].
Qed.

Section slots.
  Context `{!noprolG Σ, !uniqTokG Σ, !ticketSupplyG Σ}.
  Variables (slot : nat -> loc) (item : nat -> val) (capacity : nat).

  Definition virgin_slots pos : vProp Σ :=
    ([∗ list] k ∈ seq pos (capacity - pos), ∃ old : val, slot k ↦ old)%I.

  Lemma virgin_head pos : (pos < capacity)%nat ->
    virgin_slots pos ⊣⊢ (∃ old : val, slot pos ↦ old) ∗ virgin_slots (S pos).
  Proof.
    intros Hroom. rewrite /virgin_slots.
    replace (capacity - pos)%nat with (S (capacity - S pos)) by lia.
    by rewrite /=.
  Qed.

  (** On the first lap the writing endpoint owns the untouched cell. On every
      later lap its grant covers the previous incarnation's retirement, and
      the supply yields the unique permission to recover that very cell. *)
  Lemma stage_available readγ reuseγ pos grant tid
      (room : (grant <= pos < grant + capacity)%nat)
      (aliased : (capacity <= pos)%nat -> slot (pos - capacity)%nat = slot pos) :
    {{{ virgin_slots pos ∗ supply_tail reuseγ (pos - capacity)%nat ∗
        certified_prefix (λ j, dynamic_slot reuseγ j (slot j) (item j)) grant }}}
      (let: "slot" := #(slot pos) in "slot" <- item pos) @ tid; ⊤
    {{{ RET #☠; virgin_slots (S pos) ∗ supply_tail reuseγ (S pos - capacity)%nat ∗
        dynamic_slot readγ pos (slot pos) (item pos) }}}.
  Proof.
    iIntros (Φ) "(Slots & Tail & #Retired) Post".
    destruct (lt_dec pos capacity) as [Hvirgin|Hreuse].
    - rewrite virgin_head; last done. iDestruct "Slots" as "[Cell Slots]".
      iDestruct "Cell" as (old) "Cell".
      wp_let. wp_apply (stage_dynamic readγ pos with "Cell").
      iIntros "Ready". iApply "Post".
      replace (S pos - capacity)%nat with (pos - capacity)%nat by lia. iFrame.
    - set (prev := (pos - capacity)%nat).
      iDestruct ("Retired" $! prev with "[%]") as "#Cell"; first (unfold prev; lia).
      assert (E : slot prev = slot pos) by (apply aliased; lia). iEval (rewrite E) in "Cell".
      wp_apply (reuse_dynamic reuseγ readγ prev pos (slot pos) (item prev) (item pos) tid
                  with "[$Tail $Cell]").
      iIntros "[Tail Ready]". iApply "Post".
      replace (S pos - capacity)%nat with (S prev) by (unfold prev; lia).
      iFrame. rewrite /virgin_slots. replace (capacity - S pos)%nat with 0%nat by lia. done.
  Qed.
End slots.

Section allocation.
  Context `{!noprolG Σ}.

  Lemma virgin_array base capacity (old : val) :
    base ↦∗ repeat old capacity ⊢ virgin_slots (ring_slot base capacity) capacity 0.
  Proof.
    rewrite /virgin_slots Nat.sub_0_r.
    iIntros "Array". iDestruct (own_loc_na_vec_repeat with "Array") as "Cells".
    iApply (big_sepL_mono with "Cells"). iIntros (i k Hk) "Cell".
    have Hin : k ∈ seq 0 capacity by eapply elem_of_list_lookup_2.
    apply elem_of_list_In, in_seq in Hin.
    rewrite /ring_slot Nat.mod_small; last lia. by iExists old.
  Qed.

  Lemma allocate_slots capacity tid (positive : (0 < capacity)%nat) :
    {{{ True }}} Alloc #(Z.of_nat capacity) @ tid; ⊤
    {{{ (base : loc), RET #base;
        ⎡†base…capacity⎤ ∗ virgin_slots (ring_slot base capacity) capacity 0 }}}.
  Proof.
    iIntros (Φ) "_ Post". wp_apply (wp_alloc with "[//]"); [done|lia|].
    iIntros (base) "(Free & Cells & _)". rewrite Nat2Z.id.
    iApply "Post". iFrame "Free". by iApply virgin_array.
  Qed.
End allocation.
