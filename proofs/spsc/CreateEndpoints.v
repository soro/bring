From stdpp Require Import list_numbers.
From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol GuardedRead EndpointInit
  Reclamation TicketSupply SlotArray ReaderProgress Endpoints.
Require Import iris.prelude.options.

Section creation.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val).

  (** An allocated array contains one location per first-lap ticket. The model
      never reads these initial values; staging overwrites each one first. *)
  Lemma fresh_slot_array :
    payload_base q ↦∗ repeat #☠ (ring_capacity q) -∗
    virgin_slots (cell_for q) (ring_capacity q) 0%nat.
  Proof.
    rewrite /virgin_slots Nat.sub_0_r.
    iIntros "Array". iDestruct (own_loc_na_vec_repeat with "Array") as "Cells".
    iApply (big_sepL_mono with "Cells"). intros k i Hlookup.
    assert (Hi : (i < ring_capacity q)%nat).
    { assert (i ∈ seq 0 (ring_capacity q)) by (eapply elem_of_list_lookup_2; eauto).
      apply elem_of_seq in H. lia. }
    rewrite /cell_for /ring_slot Nat.mod_small; last done. iIntros "Cell". by iExists #☠.
  Qed.

  (** All ghost identities are chosen by the proof. The endpoints together
      own the complete supply for future tickets, the array, and the cursors. *)
  Lemma create_endpoints :
    valid_layout q →
    ([∗ list] k ∈ bank_keys (bank_count q), bank_cell q k ↦ #0) -∗
    reclaim_cell q ↦ #0 -∗ limit_cell q ↦ #(word q (ring_capacity q)) -∗
    reader_boundary q ↦ #(word q (segment_size q)) -∗
    payload_base q ↦∗ repeat #☠ (ring_capacity q) ={⊤}=∗
    ∃ g, writer_endpoint q item g 0 0 ∗ reader_endpoint q item g 0 0 0.
  Proof.
    iIntros ((Hs & Hb & Hcapacity & Hmod & Hsegment)) "Banks Reclaim Limit Boundary Array".
    assert (Hm : (0 < counter_modulus q)%Z) by lia.
    assert (Hword : word q 0%nat = 0%Z) by (apply Z.mod_0_l; lia).
    iDestruct (fresh_slot_array with "Array") as "Slots".
    iMod init_ticket_supplies as (readγ reuseγ) "[ReadSupply ReuseSupply]".
    iMod reader_progress_alloc as (progressγ) "Progress".
    set (names_for := λ (names : Z → gname) (r : gname),
       {| bank_names := names; read_supply := readγ; reuse_supply := reuseγ; reclaim_name := r; progress_name := progressγ |}).
    iMod (init_publication_banks (block_stride q) (bank_count q) (counter_modulus q)
      (bank_cell q) (λ names, publication q item (names_for names 1%positive)) Hb Hm
      with "Banks") as (names) "(W & #Readers & #Initial)".
    set (temporary := names_for names 1%positive).
    iMod (bank_init (retirement q item temporary) (word q) (reclaim_cell q) with "[Reclaim]")
      as (cursor t) "[CursorW #CursorR]"; first by rewrite Hword.
    set (g := names_for names cursor).
    iAssert (publication_writers (all_banks q g) (publication q item g) (word q) 0)
      with "[W]" as "Owners".
    { iApply (big_sepL_mono with "W"). iIntros (j p Hj) "W".
      iDestruct "W" as (s) "W". iExists s, 0%nat, #0. by iFrame. }
    iAssert (□ ∀ cert : nat → vProp Σ, certified_prefix cert 0%nat)%I as "#Empty".
    { iModIntro. iIntros (cert i Hi). lia. }
    iAssert (completed_observations (block_stride q) (bank_count q) (bank_cell q) names 0%nat)
      as "#Complete"; first by iApply no_completed_observations.
    iModIntro. iExists g. iSplitL "Owners Slots CursorR Limit ReuseSupply".
    - rewrite /writer_endpoint. iFrame "Owners Slots Initial Complete Limit".
      iSplit; first (iPureIntro; lia). iFrame "ReuseSupply". iSplit; first by iApply "Empty".
      iSplit; first by iApply "Empty". iExists t, #(word q 0%nat). iFrame "CursorR".
    - rewrite /reader_endpoint. iFrame "ReadSupply Readers Progress Boundary". iSplit; first (iPureIntro; lia).
      iSplit; first by iApply "Empty". iSplit; first by iApply "Empty". iSplit.
      + iExists 0%nat. iSplit; first (iPureIntro; lia). by iApply "Initial".
      + iSplit.
        * iDestruct ("Readers" $! 0%nat) as (s) "#R". iExists 0%nat, s, #(word q 0%nat). done.
        * iExists t. iFrame "CursorW".
  Qed.
End creation.

Fixpoint zero_counters (cells : list loc) : expr :=
  match cells with
  | nil => Skip
  | l :: rest => (#l <- #0 ;; zero_counters rest)%E
  end.

Local Lemma zero_counters_closed cells : Closed [] (zero_counters cells).
Proof. induction cells; simpl; solve_closed. Qed.

Section constructor.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ}.

  Local Lemma zero_counters_spec cells tid :
    {{{ [∗ list] l ∈ cells, ∃ old : val, l ↦ old }}}
      zero_counters cells @ tid; ⊤
    {{{ RET #☠; [∗ list] l ∈ cells, l ↦ #0 }}}.
  Proof.
    induction cells as [|l rest IH]; iIntros (Φ) "Cells Post".
    - simpl. wp_pures. by iApply "Post".
    - iDestruct "Cells" as "[First Rest]". iDestruct "First" as (old) "Cell".
      simpl. pose proof (zero_counters_closed rest). wp_write.
      wp_apply (IH with "Rest"). iIntros "Rest". iApply "Post". by iFrame.
  Qed.
End constructor.

Definition initialize_queue (q : ring_layout) : expr :=
  (zero_counters (reclaim_cell q :: map (bank_cell q) (bank_keys (bank_count q))) ;;
   #(limit_cell q) <- #(word q (ring_capacity q)) ;;
   #(reader_boundary q) <- #(word q (segment_size q)))%E.

Section constructor_endpoints.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val).

  (** The caller supplies allocated storage. The constructor clears the public
      counters and sets the writer limit and reader segment boundary. Until a
      ticket is staged, the writer owns its uninitialized payload slot. *)
  Lemma initialize_queue_spec tid (cursor_old limit_old boundary_old : val) :
    valid_layout q →
    {{{ ([∗ list] k ∈ bank_keys (bank_count q), ∃ old : val, bank_cell q k ↦ old) ∗
        reclaim_cell q ↦ cursor_old ∗ limit_cell q ↦ limit_old ∗ reader_boundary q ↦ boundary_old ∗
        payload_base q ↦∗ repeat #☠ (ring_capacity q) }}}
      initialize_queue q @ tid; ⊤
    {{{ g, RET #☠; writer_endpoint q item g 0 0 ∗ reader_endpoint q item g 0 0 0 }}}.
  Proof.
    iIntros (Hvalid Φ) "(Banks & Cursor & Limit & Boundary & Cells) Post".
    rewrite /initialize_queue.
    wp_apply (zero_counters_spec
      (reclaim_cell q :: map (bank_cell q) (bank_keys (bank_count q))) tid with "[Cursor Banks]").
    { iEval (rewrite big_sepL_cons big_sepL_fmap). iFrame "Banks". by iExists cursor_old. }
    iIntros "[Cursor Banks]". iEval (rewrite big_sepL_fmap) in "Banks".
    wp_seq. iApply wp_fupd. wp_write. wp_write.
    iMod (create_endpoints q item Hvalid with "Banks Cursor Limit Boundary Cells") as (g) "[W R]".
    iApply ("Post" $! g). by iFrame.
  Qed.
End constructor_endpoints.
