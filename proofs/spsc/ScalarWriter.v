From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import protocols surface_iSP.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry Capacity BankProtocol GuardedRead ProducerSnapshots
  Reclamation TicketSupply SlotArray ReaderProgress Endpoints WriterBanks WordLayout.
Require Import iris.prelude.options.

Lemma singleton_target q g pos : valid_layout q →
  map fst (batch_targets (block_stride q) (bank_count q) (bank_cell q) (bank_names g) pos 1) =
  [bank_loc q pos].
Proof.
  intros (Hs & Hb & Hring & Hm & Hseg). rewrite /batch_targets /target_at.
  have Hcount : loop_banks (block_stride q) (bank_count q) (Z.of_nat pos) 1 = 1.
  { unfold loop_banks. pose proof (Z.mod_pos_bound (Z.of_nat pos) (block_stride q) Hs).
    replace (Z.of_nat pos mod block_stride q + 1 + block_stride q - 1)%Z
        with ((Z.of_nat pos mod block_stride q) + 1 * block_stride q)%Z by ring.
    rewrite Z.div_add; last lia. rewrite Z.div_small; last lia. apply Z.min_l; lia. }
  change (Z.of_nat 1) with 1%Z. rewrite Hcount /=.
  rewrite Z.add_0_r. done.
Qed.

Definition check_write_room q (w : Z) : expr :=
  (if: !#(limit_cell q) = #w then
     refresh_grant (reclaim_cell q) (limit_cell q) w (Z.of_nat (ring_capacity q)) (counter_modulus q)
   else #true)%E.

Definition commit_scalar q w (v : val) : expr :=
  ((let: "slot" := #(word_slot q w) in "slot" <- v) ;;
    publish_banks [word_bank q w] (next_word q w))%E.

Definition try_write_scalar q w (v : val) : expr :=
  (if: check_write_room q w then commit_scalar q w v ;; #true else #false)%E.

Section writer.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val) (g : endpoint_names).

  (** Refresh only after exhausting the local limit. An unsuccessful acquire
      returns an endpoint that can be retried; neither path consumes a slot. *)
  Lemma check_write_room_spec pos grant tid : valid_layout q →
    {{{ writer_endpoint q item g pos grant }}}
      check_write_room q (word q pos) @ tid; ⊤
    {{{ (n : nat) (ok : bool), RET #ok;
        ⌜(grant ≤ n ≤ pos)%nat ∧
         (if ok then (pos < n + ring_capacity q)%nat else pos = (n + ring_capacity q)%nat)⌝ ∗
        writer_endpoint q item g pos n }}}.
  Proof.
    intros (Hs & Hb & Hring & Hm & Hseg).
    iIntros (Φ) "(%Hbounds & T & V & W & #C & #P & #Z & #D & #R & L) Post".
    have Hcap : (0 < Z.of_nat (ring_capacity q) < counter_modulus q)%Z by nia.
    have [_ Htest] := writer_cached_room (counter_modulus q) (Z.of_nat (ring_capacity q))
      (Z.of_nat pos) (Z.of_nat grant) Hcap ltac:(lia).
    rewrite /check_write_room. wp_read. wp_op. case_bool_decide as Heq; wp_if.
    - have Efull : pos = (grant + ring_capacity q)%nat.
      { destruct (Nat.eq_dec pos (grant + ring_capacity q)%nat); first done.
        exfalso. apply (proj2 Htest); [lia|]. unfold word in Heq.
        rewrite Nat2Z.inj_add in Heq. congruence. }
      iDestruct "R" as (t v) "#R". iEval (rewrite -Efull) in "L".
      wp_apply (refresh_grant_spec (all_banks q g) (publication q item g) (consumed_slot q item g)
         (ring_capacity q) (counter_modulus q) (reclaim_cell q) (limit_cell q) (reclaim_name g)
         t grant pos v tid Hcap Efull with "[$R $W $L]").
      iIntros (t' n ok) "(%Hr & #Rnew & #Cut & #Retired & W & L)".
      iApply ("Post" $! n ok). iSplit; first (iPureIntro; destruct ok; simpl in *; lia).
      rewrite /writer_endpoint. iFrame "T V W C P Z Retired L". iSplit; first (iPureIntro; lia).
      iExists t', #(word q n). done.
    - have Hroom : (pos < grant + ring_capacity q)%nat.
      { destruct (Nat.eq_dec pos (grant + ring_capacity q)%nat) as [->|?]; [exfalso; apply Heq; done|lia]. }
      iApply ("Post" $! grant true). iSplit; first (iPureIntro; simpl; lia).
      by iFrame "T V W C P Z D R L".
  Qed.

  (** The payload cell is either untouched or covered by the last acquired
      reclamation. The publication step returns the complete bank array. *)
  Lemma commit_scalar_spec pos grant tid : valid_layout q → word_layout q →
    (pos < grant + ring_capacity q)%nat →
    {{{ writer_endpoint q item g pos grant }}}
      commit_scalar q (word q pos) (item pos) @ tid; ⊤
    {{{ RET #☠; writer_endpoint q item g (S pos) grant }}}.
  Proof.
    intros Hlayout Hword Hroom. destruct Hlayout as (Hs & Hb & Hring & Hm & Hseg).
    have Hlayout : valid_layout q by unfold valid_layout; intuition.
    iIntros (Φ) "(%Hbounds & T & V & W & #C & #P & #Z & #D & #R & L) Post".
    rewrite /commit_scalar (word_slot_correct _ _ Hlayout Hword).
    rewrite (word_bank_correct _ _ Hlayout Hword) (next_word_correct _ _ Hlayout).
    iAssert (certified_prefix (λ j, dynamic_slot (reuse_supply g) j (cell_for q j) (item j)) grant) as "#Slots".
    { iIntros (j Hj). iDestruct ("D" $! j with "[% //]") as "[$ _]". }
    iAssert (certified_prefix (retirement_progress (progress_name g)) grant) as "#Bounds".
    { iIntros (j Hj). iDestruct ("D" $! j with "[% //]") as "[_ $]". }
    iDestruct (grant_allows_ticket (progress_name g) (ring_capacity q) grant pos Hroom with "Bounds") as "#Issued".
    have Halias : (ring_capacity q <= pos)%nat → cell_for q (pos - ring_capacity q)%nat = cell_for q pos.
    { intros Hcycle. apply ring_slot_previous. nia. }
    pose proof (publish_banks_closed (publication q item g) (word q) [bank_loc q pos] (word q (S pos))) as Hclosed.
    iApply (wp_bind [SeqCtx (publish_banks [bank_loc q pos] (word q (S pos)))]); first done.
    iApply (stage_available (cell_for q) item (ring_capacity q) (read_supply g) (reuse_supply g)
       pos grant tid ltac:(lia) Halias with "[$V $T $Slots]"). iNext.
    iIntros "(V & T & #Ready)". simpl. wp_seq.
    iAssert (certified_prefix (initialized q item g) (S pos)) as "#New".
    { iIntros (j Hj). destruct (Nat.eq_dec j pos) as [->|Hj'].
      - iFrame "Ready Issued".
      - iDestruct ("P" $! j with "[%]") as "[$ _]". lia. }
    fold (publish_banks [bank_loc q pos] (word q (S pos))).
    rewrite -(singleton_target q g pos Hlayout).
    replace (S pos) with (pos + 1)%nat by lia.
    wp_apply (publish_with_all_writers (block_stride q) (bank_count q) (Z.of_nat (ring_capacity q))
       (counter_modulus q) (bank_cell q) (bank_names g) (initialized q item g) pos 1 tid
       Hs Hb Hring ltac:(nia) with "[$C $Z $New $P $W]").
    iIntros "(W & #C' & #P')". iApply "Post".
    replace (pos + 1)%nat with (S pos) by lia.
    rewrite /writer_endpoint. iFrame "T V W C' P' Z D R L". iPureIntro. lia.
  Qed.

  Theorem try_write_scalar_spec pos grant tid :
    valid_layout q → word_layout q →
    {{{ writer_endpoint q item g pos grant }}}
      try_write_scalar q (word q pos) (item pos) @ tid; ⊤
    {{{ (n : nat) (ok : bool), RET #ok;
        ⌜(grant ≤ n ≤ pos)%nat ∧ (if ok then (pos < n + ring_capacity q)%nat
                                    else pos = (n + ring_capacity q)%nat)⌝ ∗
        writer_endpoint q item g (if ok then S pos else pos) n }}}.
  Proof.
    iIntros (Hg Hw Φ) "W Post". rewrite /try_write_scalar.
    wp_apply (check_write_room_spec pos grant tid Hg with "W").
    iIntros (n ok) "[%Hr W]". destruct ok; wp_if.
    - wp_apply (commit_scalar_spec pos n tid Hg Hw (proj2 Hr) with "W").
      iIntros "W". wp_seq. iApply ("Post" $! n true). by iFrame.
    - iApply ("Post" $! n false). by iFrame.
  Qed.
End writer.
