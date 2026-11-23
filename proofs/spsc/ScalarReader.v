From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import protocols surface_iSP.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol EndpointInit GuardedRead
  Reclamation TicketSupply ReaderProgress Endpoints WordLayout.
Require Import iris.prelude.options.

Definition scalar_limit q (cached released : nat) :=
  Nat.min cached (released + segment_size q).

(** Each private word has a runtime location so a later call can reuse an
    acquired end. The position argument is the next unread machine ticket. *)
Definition poll_publication q (cache : loc) (p : Z) : expr :=
  (let: "seen" := !ᵃᶜ #(word_bank q p) in
   let: "distance" := ("seen" - #p) `mod` #(counter_modulus q) in
   if: "distance" ≤ #0 then #false
   else if: "distance" ≤ #(Z.of_nat (ring_capacity q)) then #cache <- "seen" ;; #true
   else #false)%E.

Definition reset_reader_limit q (cache limit : loc) (p : Z) : expr :=
  (let: "published" := (!#cache - #p) `mod` #(counter_modulus q) in
   let: "segment" := (!#(reader_boundary q) - #p) `mod` #(counter_modulus q) in
   let: "available" := if: "published" ≤ "segment" then "published" else "segment" in
   #limit <- ((#p + "available") `mod` #(counter_modulus q)))%E.

Definition ensure_publication q (cache : loc) (p : Z) : expr :=
  (if: !#cache = #p then poll_publication q cache p else #true)%E.

Definition prepare_reader q (cache limit : loc) (p : Z) : expr :=
  (if: !#limit = #p then
     release_if_complete (reclaim_cell q) (reader_boundary q) p
       (Z.of_nat (segment_size q)) (counter_modulus q) ;;
     let: "ready" := ensure_publication q cache p in
     if: "ready" then reset_reader_limit q cache limit p ;; #true else #false
   else #true)%E.

Definition try_read_scalar q (cache limit out : loc) (p : Z) : expr :=
  (if: prepare_reader q cache limit p then
     let: "item" := (let: "slot" := #(word_slot q p) in !"slot") in
     #out <- "item" ;; #true
   else #false)%E.

Section reader.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ,
            !ticketSupplyG Σ, !mono_natG Σ}.
  Variables (q : ring_layout) (item : nat → val) (g : endpoint_names).

  Local Definition prepared (cache limit : loc) (pos cached released : nat) : vProp Σ :=
    (reader_endpoint q item g pos cached released ∗ cache ↦ #(word q cached) ∗
     limit ↦ #(word q (scalar_limit q cached released)))%I.

  (** An explicit release at a boundary leaves the fast limit at [pos].
      Preparation recognizes that value and rebuilds the fast limit on demand. *)
  Definition scalar_reader (cache limit : loc) (pos cached released : nat) : vProp Σ :=
    (reader_endpoint q item g pos cached released ∗ cache ↦ #(word q cached) ∗
     ∃ f : nat, ⌜f = scalar_limit q cached released ∨ f = pos⌝ ∗ limit ↦ #(word q f))%I.

  Lemma scalar_reader_initial cache limit : valid_layout q →
    reader_endpoint q item g 0 0 0 -∗ cache ↦ #0 -∗ limit ↦ #0 -∗ scalar_reader cache limit 0 0 0.
  Proof.
    iIntros ((Hs & Hb & Hring & Hm & Hseg)) "E C L".
    have Ezero : word q 0 = 0%Z by (unfold word; rewrite Z.mod_0_l; [done|nia]).
    rewrite /scalar_reader Ezero. iFrame "E C". iExists 0%nat. rewrite Ezero. iFrame. by iRight.
  Qed.

  Local Lemma prepared_scalar cache limit pos cached released :
    prepared cache limit pos cached released -∗ scalar_reader cache limit pos cached released.
  Proof.
    iIntros "(E & C & L)". iFrame "E C". iExists (scalar_limit q cached released). iFrame. by iLeft.
  Qed.

  Local Lemma publication_bound pos n :
    reader_progress (progress_name g) pos -∗ certified_prefix (publication q item g) n -∗
    ⌜(n ≤ pos + ring_capacity q)%nat⌝ ∗ reader_progress (progress_name g) pos.
  Proof.
    iIntros "A #P". iApply (acquired_within_capacity with "A []").
    iIntros (j Hj). iDestruct ("P" $! j with "[% //]") as "[[_ $] _]".
  Qed.

  Local Lemma equal_words_in_window low high : valid_layout q →
    (low ≤ high ≤ low + ring_capacity q)%nat →
    word q low = word q high → low = high.
  Proof.
    intros (Hs & Hb & Hring & Hm & Hseg) Hwindow Heq.
    have Hdist := forward_distance_exact (counter_modulus q) (Z.of_nat low) (Z.of_nat high) ltac:(lia).
    change ((word q high - word q low) mod counter_modulus q = Z.of_nat high - Z.of_nat low)%Z in Hdist.
    rewrite Heq Z.sub_diag Z.mod_0_l in Hdist; lia.
  Qed.

  (** A stale sample leaves the last cached frontier and its source intact.
      Successful acquisition saves the observed machine word before returning. *)
  Local Lemma poll_publication_spec cache pos released tid : valid_layout q → word_layout q →
    {{{ reader_endpoint q item g pos pos released ∗ cache ↦ #(word q pos) }}}
      poll_publication q cache (word q pos) @ tid; ⊤
    {{{ (cached : nat) (ok : bool), RET #ok;
        ⌜if ok then (pos < cached)%nat else cached = pos⌝ ∗
        reader_endpoint q item g pos cached released ∗ cache ↦ #(word q cached) }}}.
  Proof.
    intros Hlayout Hwords. destruct Hlayout as (Hs & Hb & Hring & Hm & Hseg).
    have Hlayout : valid_layout q by unfold valid_layout; intuition.
    iIntros (Φ) "[E Cache] Post".
    iDestruct "E" as "(%Bounds & A & Tail & #Done & #Prefix & #Floor & #Init & #Source & W & Boundary)".
    iDestruct ("Init" $! pos) as (t) "#Zero".
    iDestruct "Floor" as (floor Hage) "#Seen".
    iDestruct (recover_bank_reader with "Zero Seen") as (t0 v0) "#Read".
    rewrite /poll_publication (word_bank_correct _ _ Hlayout Hwords).
    wp_apply (bank_acquire (publication q item g) (word q) with "Read").
    iIntros (t' n) "(%Hlower & #R & #P)".
    wp_let. wp_op. wp_op. wp_let. wp_op.
    iDestruct (publication_bound with "A P") as "(%Hbound & A)".
    case_bool_decide as Hz; wp_if.
    - iApply ("Post" $! pos false). iFrame "Cache". iSplit; first done.
      rewrite /reader_endpoint. iFrame "A Tail Done Prefix Init Source W Boundary".
      iSplit; first done. iExists floor. by iFrame "Seen".
    - wp_op. case_bool_decide as Hroom; wp_if.
      + assert (Hforward : (pos < n)%nat).
        { apply Nat2Z.inj_lt.
          apply (proj1 (available_iff_forward (counter_modulus q) (Z.of_nat (ring_capacity q))
             (Z.of_nat n) (Z.of_nat pos) ltac:(nia) Hm ltac:(lia) ltac:(lia))).
          unfold observed_available. unfold word in Hz, Hroom. lia. }
        wp_write. iApply ("Post" $! n true). iFrame "Cache". iSplit; first done.
        rewrite /reader_endpoint. iFrame "A Tail Done P Init W Boundary".
        iSplit; first (iPureIntro; lia). iSplit.
        { destruct n as [|k]; first lia. iDestruct ("P" $! k with "[%]") as "[_ $]". lia. }
        iExists pos,t',#(word q n). done.
      + iApply ("Post" $! pos false). iFrame "Cache". iSplit; first done.
        rewrite /reader_endpoint. iFrame "A Tail Done Prefix Init Source W Boundary".
        iSplit; first done. iExists floor. by iFrame "Seen".
  Qed.

  Local Lemma release_endpoint_spec pos cached released tid : valid_layout q →
    {{{ reader_endpoint q item g pos cached released }}}
      release_if_complete (reclaim_cell q) (reader_boundary q) (word q pos)
        (Z.of_nat (segment_size q)) (counter_modulus q) @ tid; ⊤
    {{{ (r : nat), RET #☠;
        ⌜(released ≤ r ∧ pos < r + segment_size q)%nat ∧
          r = (if decide (pos = (released + segment_size q)%nat) then pos else released)⌝ ∗
        reader_endpoint q item g pos cached r }}}.
  Proof.
    intros (Hs & Hb & Hring & Hm & Hseg).
    iIntros (Φ) "(%Bounds & A & Tail & #Done & #P & #Floor & #Init & #Source & W & Boundary) Post".
    iDestruct "Source" as (s tr v) "#Source". iDestruct "W" as (tw) "W".
    wp_apply (release_if_complete_spec (all_banks q g) (publication q item g) (consumed_slot q item g)
        (segment_size q) (counter_modulus q) (bank_loc q s) (bank_id q g s) tr
        cached released pos v (reclaim_cell q) (reclaim_name g) tw (reader_boundary q) tid
        (bank_for_member q g s Hb) ltac:(lia) ltac:(lia) ltac:(lia) with "[$Source $Done $W $Boundary]").
    iIntros (tw' r) "(%Er & W & Boundary)".
    have Br : (released ≤ r ≤ pos ∧ pos < r + segment_size q)%nat by (destruct (decide _); subst r; lia).
    iApply ("Post" $! r). iSplit; first (iPureIntro; split; [lia|done]).
    rewrite /reader_endpoint. iFrame "A Tail Done P Floor Init Boundary".
    iSplit; first (iPureIntro; lia). iSplit; [by iExists s,tr,v|by iExists tw'].
  Qed.

  Local Lemma reset_limit_spec cache limit pos cached r previous tid : valid_layout q →
    {{{ reader_endpoint q item g pos cached r ∗ cache ↦ #(word q cached) ∗ limit ↦ previous }}}
      reset_reader_limit q cache limit (word q pos) @ tid; ⊤
    {{{ RET #☠; prepared cache limit pos cached r }}}.
  Proof.
    intros (Hs & Hb & Hring & Hm & Hseg).
    iIntros (Φ) "(E & C & L) Post".
    iDestruct "E" as "(%Bounds & A & Tail & #Done & #P & #Floor & #Init & #Source & W & Boundary)".
    iDestruct (publication_bound with "A P") as "[%Upper A]".
    have Hlimit := cached_read_limit (counter_modulus q) (Z.of_nat pos) (Z.of_nat cached)
       (Z.of_nat (r + segment_size q)%nat) ltac:(lia) ltac:(lia).
    rewrite -Nat2Z.inj_min in Hlimit.
    change ((word q pos + Z.min ((word q cached - word q pos) mod counter_modulus q)
                     ((word q (r + segment_size q)%nat - word q pos) mod counter_modulus q))
               mod counter_modulus q = word q (scalar_limit q cached r))%Z in Hlimit.
    rewrite /reset_reader_limit. wp_read. wp_op. wp_op. wp_let.
    wp_read. wp_op. wp_op. wp_let. wp_op. case_bool_decide as Hmin; wp_if.
    - rewrite Z.min_l in Hlimit; last done. wp_let. wp_op. wp_op. wp_write.
      iApply "Post". rewrite /prepared /reader_endpoint. rewrite Hlimit.
      by iFrame "A Tail Done P Floor Init Source W Boundary C L".
    - rewrite Z.min_r in Hlimit; last lia. wp_let. wp_op. wp_op. wp_write.
      iApply "Post". rewrite /prepared /reader_endpoint. rewrite Hlimit.
      by iFrame "A Tail Done P Floor Init Source W Boundary C L".
  Qed.

  Local Lemma endpoint_bounds pos cached r :
    reader_endpoint q item g pos cached r -∗
    ⌜(r ≤ pos ≤ cached ∧ pos ≤ r + segment_size q ∧ cached ≤ pos + ring_capacity q)%nat⌝ ∗
    reader_endpoint q item g pos cached r.
  Proof.
    iIntros "(%B & A & Tail & #Done & #P & #Floor & #Init & #Source & W & Boundary)".
    iDestruct (publication_bound with "A P") as "[%H A]".
    iSplit; first (iPureIntro; lia). by iFrame "A Tail Done P Floor Init Source W Boundary".
  Qed.

  (** Explicit release can follow any read, even when the final payload was
      the last item in its segment. Its implementation writes no cache word. *)
  Theorem release_scalar_spec cache limit pos cached released tid : valid_layout q →
    {{{ scalar_reader cache limit pos cached released }}}
      release_if_complete (reclaim_cell q) (reader_boundary q) (word q pos)
        (Z.of_nat (segment_size q)) (counter_modulus q) @ tid; ⊤
    {{{ r, RET #☠; ⌜r = (if decide (pos = (released + segment_size q)%nat) then pos else released)⌝ ∗
         scalar_reader cache limit pos cached r }}}.
  Proof.
    iIntros (Hlayout Φ) "(E & C & L) Post".
    iDestruct "L" as (f Hf) "L". iDestruct (endpoint_bounds with "E") as "[%B E]".
    wp_apply (release_endpoint_spec pos cached released tid Hlayout with "E").
    iIntros (r) "[%Br E]". destruct Br as [Bnew Er].
    iApply ("Post" $! r). iSplit; first done.
    iFrame "E C". iExists f. iFrame. iPureIntro.
    destruct Hf as [Ef | Ef]; subst f; [|by right].
    destruct (decide _) as [Hit|Partial]; subst r; [right|by left].
    unfold scalar_limit. rewrite -Hit. apply Nat.min_r. lia.
  Qed.

  Local Lemma ensure_publication_spec cache pos cached released tid : valid_layout q → word_layout q →
    {{{ reader_endpoint q item g pos cached released ∗ cache ↦ #(word q cached) }}}
      ensure_publication q cache (word q pos) @ tid; ⊤
    {{{ (n : nat) (ok : bool), RET #ok;
        ⌜if ok then (pos < n)%nat else n = pos⌝ ∗
        reader_endpoint q item g pos n released ∗ cache ↦ #(word q n) }}}.
  Proof.
    iIntros (Hlayout Hperiod Φ) "[E C] Post".
    iDestruct (endpoint_bounds with "E") as "[%B E]".
    rewrite /ensure_publication. wp_read. wp_op. case_bool_decide as Heq; wp_if.
    - have E : pos = cached by (apply equal_words_in_window; [done|lia|congruence]).
      subst cached. wp_apply (poll_publication_spec cache pos released tid Hlayout Hperiod with "[$E $C]").
      iIntros (n ok) "H". by iApply "Post".
    - have Hlt : (pos < cached)%nat by (destruct (Nat.eq_dec pos cached) as [->|]; [exfalso; apply Heq; done|lia]).
      iApply ("Post" $! cached true). by iFrame.
  Qed.

  Local Lemma prepare_reader_spec cache limit pos cached released tid : valid_layout q → word_layout q →
    {{{ scalar_reader cache limit pos cached released }}}
      prepare_reader q cache limit (word q pos) @ tid; ⊤
    {{{ (n r : nat) (ok : bool), RET #ok;
        ⌜if ok then (pos < n ∧ pos < r + segment_size q)%nat else n = pos⌝ ∗
        prepared cache limit pos n r }}}.
  Proof.
    iIntros (Hlayout Hperiod Φ) "(E & C & L) Post".
    iDestruct "L" as (f Hf) "L".
    iDestruct (endpoint_bounds with "E") as "[%B E]".
    rewrite /prepare_reader. wp_read. wp_op. case_bool_decide as Heq; wp_if.
    - have Hensure : Closed [] (ensure_publication q cache (word q pos))
          by (unfold ensure_publication, poll_publication; solve_closed).
      have Hreset : Closed [] (reset_reader_limit q cache limit (word q pos))
          by (unfold reset_reader_limit; solve_closed).
      wp_apply (release_endpoint_spec pos cached released tid Hlayout with "E").
      iIntros (r) "[%Br E]". wp_seq.
      wp_apply (ensure_publication_spec cache pos cached r tid Hlayout Hperiod with "[$E $C]").
      iIntros (n ok) "(%Bn & E & C)". wp_let. destruct ok; wp_if.
      + wp_apply (reset_limit_spec cache limit pos n r _ tid Hlayout with "[$E $C $L]").
        iIntros "Ready". wp_pures. iApply ("Post" $! n r true). iFrame. iPureIntro. simpl in *. lia.
      + subst n. iApply ("Post" $! pos r false). iSplit; first done.
        rewrite /prepared. iFrame "E C".
        have Enew : scalar_limit q pos r = pos by (apply Nat.min_l; lia).
        rewrite Enew.
        have Elimit : word q f = word q pos by congruence.
        by iEval (rewrite Elimit) in "L".
    - destruct Hf as [Ef | Ef]; subst f; last by exfalso; apply Heq.
      have Hlt : (pos < scalar_limit q cached released)%nat.
      { destruct (Nat.eq_dec pos (scalar_limit q cached released)) as [E|Hne].
        - exfalso. apply Heq. congruence.
        - unfold scalar_limit in *. lia. }
      iApply ("Post" $! cached released true). iSplit; last by iFrame.
      iPureIntro. unfold scalar_limit in Hlt. lia.
  Qed.

  (** Both copies use ordinary accesses. The acquire on a previous call can
      cover this read until its cached limit, including across counter wrap.
      A successful read advances the authoritative reader only after the
      caller's destination has been written. *)
  Theorem try_read_scalar_spec cache limit out pos cached released old tid : valid_layout q → word_layout q →
    {{{ scalar_reader cache limit pos cached released ∗ out ↦ old }}}
      try_read_scalar q cache limit out (word q pos) @ tid; ⊤
    {{{ (cached' released' : nat) (ok : bool), RET #ok;
        scalar_reader cache limit (if ok then S pos else pos) cached' released' ∗
        out ↦ (if ok then item pos else old) }}}.
  Proof.
    iIntros (Hlayout Hperiod Φ) "[Ready O] Post".
    rewrite /try_read_scalar (word_slot_correct _ _ Hlayout Hperiod).
    wp_apply (prepare_reader_spec cache limit pos cached released tid Hlayout Hperiod with "Ready").
    iIntros (n r ok) "[%B Ready]". destruct ok; wp_if.
    2: { iApply ("Post" $! n r false). iFrame "O". by iApply prepared_scalar. }
    iDestruct "Ready" as "(E & C & L)".
    iDestruct "E" as "(%Bounds & A & Tail & #Done & #Prefix & #Floor & #Init & #Source & W & Boundary)".
    iDestruct ("Prefix" $! pos with "[%]") as "[[#Cell _] _]"; first (simpl in B; lia).
    iApply wp_fupd.
    wp_apply (read_dynamic_and_retire (read_supply g) (reuse_supply g) pos (cell_for q pos)
                (item pos) tid with "[$Tail $Cell]").
    iIntros "[Tail #Free]". wp_let. wp_write.
    iMod (reader_progress_advance (progress_name g) pos (S pos) ltac:(lia) with "A") as "[A #LB]".
    iAssert (certified_prefix (consumed_slot q item g) (S pos)) as "#New".
    { iIntros (j Hj). destruct (Nat.eq_dec j pos) as [->|Hne].
      - by iFrame "Free LB".
      - iApply "Done". iPureIntro. lia. }
    iModIntro. iApply ("Post" $! n r true). iFrame "O". iApply prepared_scalar.
    rewrite /prepared /reader_endpoint. iFrame "C L A Tail New Prefix Floor Init Source W Boundary".
    iPureIntro. simpl in *. lia.
  Qed.
End reader.
