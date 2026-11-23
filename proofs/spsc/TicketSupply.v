From iris.algebra Require Import coPset.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import escrows.
From gpfsl.examples Require Import nat_tokens uniq_token.
From Bring.SPSC Require Import BankProtocol.

Require Import iris.prelude.options.

Class ticketSupplyG Σ := TicketSupplyG { supply_inG : inG Σ coPset_disjR }.
Local Existing Instance supply_inG.

Definition ticketSupplyΣ : gFunctors := #[GFunctor (constRF coPset_disjR)].
Global Instance subG_ticketSupplyΣ {Σ} : subG ticketSupplyΣ Σ → ticketSupplyG Σ.
Proof. solve_inG. Qed.

Section supply.
  Context `{!ticketSupplyG Σ}.

  (** A tail is one piece of exclusive ghost state. Removing the least remaining
      ticket leaves exactly the next tail, even across a machine-counter wrap. *)
  Definition supply_tail γ i : vProp Σ := ⎡ own γ (CoPset (coPset_from_ex i)) ⎤%I.
  Definition claim_ticket γ i : vProp Σ := ⎡ own γ (CoPset {[Pos.of_succ_nat i]}) ⎤%I.

  Lemma advance_supply γ i :
    supply_tail γ i ⊢ claim_ticket γ i ∗ supply_tail γ (S i).
  Proof.
    rewrite /supply_tail /claim_ticket -embed_sep -own_op.
    rewrite coPset_disj_union; [by rewrite -coPset_from_insert|apply coPset_from_disjoint].
  Qed.

  Lemma claim_ticket_exclusive γ i :
    claim_ticket γ i ∗ claim_ticket γ i ⊢ False.
  Proof.
    rewrite /claim_ticket. iIntros "[T1 T2]".
    iCombine "T1 T2" gives %Hvalid.
    apply coPset_disj_valid_op, disjoint_singleton_l in Hvalid.
    exfalso. apply Hvalid, elem_of_singleton. done.
  Qed.

  Lemma alloc_supply : ⊢ (|==> ∃ γ, supply_tail γ 0 : vProp Σ)%I.
  Proof.
    iStartProof. iMod (own_alloc (CoPset (coPset_from_ex 0))) as (γ) "T"; [done|].
    iModIntro. iExists γ. iFrame.
  Qed.

  Lemma init_ticket_supplies :
    ⊢ (|==> ∃ readγ reuseγ, supply_tail readγ 0 ∗ supply_tail reuseγ 0 : vProp Σ)%I.
  Proof.
    iMod alloc_supply as (readγ) "R". iMod alloc_supply as (reuseγ) "W".
    iModIntro. iExists readγ, reuseγ. iFrame.
  Qed.
End supply.

Section dynamic_handoff.
  Context `{!noprolG Σ, !uniqTokG Σ, !ticketSupplyG Σ}.

  (** The bank can name the endpoint supply and the logical index before a
      producer knows the fresh escrow name for this particular payload.
      [dynamic_slot] may be copied to every bank that publishes the batch. *)
  Definition dynamic_slot γ i l v : vProp Σ :=
    (∃ η, [es claim_ticket γ i ⇝ UTok η] ∗ ticket_escrow η l v)%I.

  Global Instance dynamic_slot_persistent γ i l v : Persistent (dynamic_slot γ i l v) := _.

  Lemma escrow_dynamic γ i l v :
    l ↦ v ={⊤}=∗ dynamic_slot γ i l v.
  Proof.
    iIntros "S". iMod UTok_alloc as (η) "T".
    iMod (escrow_alloc (claim_ticket γ i) (UTok η) with "[$T]") as "#Key"; first done.
    iMod (escrow_alloc (UTok η) (l ↦ v)%I with "[$S]") as "#C"; first done.
    iModIntro. iExists η. by iFrame "Key C".
  Qed.

  Lemma claim_dynamic γ i l v :
    supply_tail γ i -∗ dynamic_slot γ i l v ={⊤}=∗
    supply_tail γ (S i) ∗ ∃ η, UTok η ∗ ticket_escrow η l v.
  Proof.
    iIntros "Tail #C". iDestruct "C" as (η) "[#Key #Cell]".
    iDestruct (advance_supply with "Tail") as "[T Tail]".
    iMod (escrow_elim with "[] Key T") as ">U"; [done| |].
    { iIntros "Two". by iApply (claim_ticket_exclusive with "Two"). }
    iModIntro. iFrame "Tail". iExists η. by iFrame "U Cell".
  Qed.

  Lemma stage_dynamic γ i l (old v : val) tid :
    {{{ l ↦ old }}} #l <- v @ tid; ⊤ {{{ RET #☠; dynamic_slot γ i l v }}}.
  Proof.
    iIntros (Φ) "S Post". iApply wp_fupd. wp_write.
    iMod (escrow_dynamic with "S") as "C". by iApply "Post".
  Qed.

  Lemma read_dynamic_and_retire readγ reuseγ i l v tid :
    {{{ supply_tail readγ i ∗ dynamic_slot readγ i l v }}}
      (let: "slot" := #l in !"slot") @ tid; ⊤
    {{{ RET v; supply_tail readγ (S i) ∗ dynamic_slot reuseγ i l v }}}.
  Proof.
    iIntros (Φ) "[Tail #C] Post". iApply wp_fupd.
    iMod (claim_dynamic with "Tail C") as "[Tail Token]".
    iDestruct "Token" as (η) "[U #Cell]".
    wp_apply (read_ticket η with "[$U $Cell]"). iIntros "S".
    iMod (escrow_dynamic with "S") as "Retired". iModIntro.
    iApply "Post". by iFrame.
  Qed.

  Lemma reuse_dynamic reuseγ readγ prev next l (old new : val) tid :
    {{{ supply_tail reuseγ prev ∗ dynamic_slot reuseγ prev l old }}}
      (let: "slot" := #l in "slot" <- new) @ tid; ⊤
    {{{ RET #☠; supply_tail reuseγ (S prev) ∗ dynamic_slot readγ next l new }}}.
  Proof.
    iIntros (Φ) "[Tail #C] Post".
    iMod (claim_dynamic with "Tail C") as "[Tail Token]".
    iDestruct "Token" as (η) "[U #Cell]".
    iMod (escrow_elim with "[] Cell U") as "S"; [done| |].
    { iIntros "[U1 U2]". by iApply (UTok_unique with "U1 U2"). }
    wp_let. wp_apply (stage_dynamic readγ next l old new tid with "S").
    iIntros "Ready". iApply "Post". by iFrame.
  Qed.
End dynamic_handoff.
