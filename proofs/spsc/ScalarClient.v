From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode lifting.
From gpfsl.gps Require Import protocols surface_iSP.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankProtocol TicketSupply ReaderProgress EndpointInit Endpoints
  WordLayout CreateEndpoints ScalarWriter ScalarReader.
Require Import iris.prelude.options.

(** Unroll a finite sequence of ordinary API calls. Each endpoint stops on its
    first failed call. Both callers advance their position only on success. *)
Fixpoint offer (q : ring_layout) (item : nat → val) (pos fuel : nat) : expr :=
  match fuel with
  | O => (Skip ;; #0)%E
  | S rest => (if: try_write_scalar q (word q pos) (item pos)
               then #1 + offer q item (S pos) rest else #0)%E
  end.

Fixpoint drain (q : ring_layout) (cache limit : loc) (pos : nat) (outs : list loc) : expr :=
  match outs with
  | [] => (Skip ;; #0)%E
  | l :: tail => (if: try_read_scalar q cache limit l (word q pos)
                  then #1 + drain q cache limit (S pos) tail else #0)%E
  end.

Local Lemma offer_closed q item pos fuel : Closed [] (offer q item pos fuel).
Proof.
  revert pos. induction fuel as [|rest IH]; intros pos; cbn [offer].
  - solve_closed.
  - have Htail := IH (S pos).
    rewrite /try_write_scalar /check_write_room /commit_scalar /Reclamation.refresh_grant /=.
    solve_closed.
Qed.

Local Lemma drain_closed q cache limit pos outs : Closed [] (drain q cache limit pos outs).
Proof.
  revert pos. induction outs as [|l tail IH]; intros pos; cbn [drain].
  - solve_closed.
  - have Htail := IH (S pos).
    rewrite /try_read_scalar /prepare_reader /ensure_publication /poll_publication /reset_reader_limit
      /Reclamation.release_if_complete /=. solve_closed.
Qed.

Section client.
  Local Set Default Proof Using "Type".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val).

  (** This predicate describes client memory. An unsuccessful read leaves
      the unused suffix of the output buffer at its original value. *)
  Fixpoint output_cells (pos count : nat) (outs : list loc) (old : val) : vProp Σ :=
    match outs with
    | [] => emp%I
    | l :: tail => (l ↦ (match count with O => old | S _ => item pos end) ∗
                    output_cells (S pos) (Nat.pred count) tail old)%I
    end.

  Lemma offer_spec g pos grant fuel tid :
    valid_layout q → word_layout q →
    {{{ writer_endpoint q item g pos grant }}}
      offer q item pos fuel @ tid; ⊤
    {{{ (sent credit : nat), RET #(Z.of_nat sent);
        ⌜(sent ≤ fuel)%nat⌝ ∗ writer_endpoint q item g (pos + sent)%nat credit }}}.
  Proof.
    intros Hq Hw. revert pos grant. induction fuel as [|rest IH]; iIntros (pos grant Φ) "W Post".
    - simpl. wp_pures. iApply ("Post" $! 0%nat grant). rewrite Nat.add_0_r. by iFrame.
    - cbn [offer]. wp_apply (try_write_scalar_spec q item g pos grant tid Hq Hw with "W").
      iIntros (credit ok) "[_ W]". destruct ok; wp_if.
      + wp_apply (IH with "W"). iIntros (n grant') "[%Hn W]". wp_op.
        replace (1 + Z.of_nat n)%Z with (Z.of_nat (S n)) by lia.
        iApply ("Post" $! (S n) grant'). replace (pos + S n)%nat with (S pos + n)%nat by lia.
        iFrame. iPureIntro. lia.
      + iApply ("Post" $! 0%nat credit). rewrite Nat.add_0_r. iFrame. iPureIntro. lia.
  Qed.

  Lemma drain_spec g cache limit pos cached released outs old tid :
    valid_layout q → word_layout q →
    {{{ scalar_reader q item g cache limit pos cached released ∗ output_cells pos 0 outs old }}}
      drain q cache limit pos outs @ tid; ⊤
    {{{ (count cached' released' : nat), RET #(Z.of_nat count);
        ⌜(count ≤ length outs)%nat⌝ ∗ output_cells pos count outs old ∗
        scalar_reader q item g cache limit (pos + count)%nat cached' released' }}}.
  Proof.
    intros Hq Hw. revert pos cached released. induction outs as [|l tail IH];
      iIntros (pos cached released Φ) "[R Dest] Post".
    - simpl. wp_pures. iApply ("Post" $! 0%nat cached released). rewrite Nat.add_0_r. by iFrame.
    - cbn [drain output_cells]. iDestruct "Dest" as "[L Tail]".
      wp_apply (try_read_scalar_spec q item g cache limit l pos cached released old tid
                  Hq Hw with "[$R $L]").
      iIntros (cached' released' ok) "[R L]". destruct ok; wp_if.
      + wp_apply (IH with "[$R $Tail]"). iIntros (n c r) "(%Hn & D & R)". wp_op.
        replace (1 + Z.of_nat n)%Z with (Z.of_nat (S n)) by lia.
        iApply ("Post" $! (S n) c r). replace (pos + S n)%nat with (S pos + n)%nat by lia.
        cbn [output_cells Nat.pred length]. iFrame. iPureIntro. lia.
      + iApply ("Post" $! 0%nat cached' released'). rewrite Nat.add_0_r.
        cbn [output_cells Nat.pred]. iFrame. iPureIntro. lia.
  Qed.

  (** A real fork in the iRC11 language. The child owns the writer endpoint
      and the parent owns the reader. A successful copy has the designated
      input value regardless of where the two threads interleave. *)
  Theorem forked_fifo_copy cache limit outs old tid :
    valid_layout q → word_layout q →
    {{{ ([∗ list] k ∈ bank_keys (bank_count q), ∃ v : val, bank_cell q k ↦ v) ∗
        reclaim_cell q ↦ #☠ ∗ limit_cell q ↦ #☠ ∗ reader_boundary q ↦ #☠ ∗
        payload_base q ↦∗ repeat #☠ (ring_capacity q) ∗
        cache ↦ #☠ ∗ limit ↦ #☠ ∗ output_cells 0 0 outs old }}}
      (initialize_queue q ;; #cache <- #0 ;; #limit <- #0 ;;
       Fork (offer q item 0 (length outs)) ;; drain q cache limit 0 outs) @ tid; ⊤
    {{{ (count : nat), RET #(Z.of_nat count);
        ⌜(count ≤ length outs)%nat⌝ ∗ output_cells 0 count outs old }}}.
  Proof using All.
    iIntros (Hq Hw Φ) "(B & C & L & S & A & Cache & Limit & Out) Post".
    have Hoffer := offer_closed q item 0 (length outs).
    have Hdrain := drain_closed q cache limit 0 outs.
    wp_apply (initialize_queue_spec q item tid #☠ #☠ #☠ Hq with "[$B $C $L $S $A]").
    iIntros (g) "[W R]". wp_seq. wp_write. wp_write.
    wp_apply (wp_fork with "[W]"); first done.
    { iIntros "!>" (tid'). wp_apply (offer_spec g 0 0 (length outs) tid' Hq Hw with "W").
      by iIntros (n credit) "_". }
    iIntros "_". wp_seq.
    iAssert (scalar_reader q item g cache limit 0 0 0) with "[R Cache Limit]" as "R".
    { by iApply (scalar_reader_initial q item g cache limit Hq with "R Cache Limit"). }
    wp_apply (drain_spec g cache limit 0 0 0 outs old tid Hq Hw with "[$R $Out]").
    iIntros (n c r) "(%Hn & D & _)". iApply ("Post" $! n). by iFrame.
  Qed.
End client.
