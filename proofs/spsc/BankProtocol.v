From stdpp Require Import namespaces.
From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols escrows.
From gpfsl.examples Require Import uniq_token.

Require Import iris.prelude.options.

(** A publication bank holds the encoded end of a logical prefix.  Its writer
    may skip arbitrarily many ends.  Reader and writer assertions refer to
    this bank only; the certificates can be shared with other banks. *)
Section prefix.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variable certificate : nat → vProp Σ.
  Context {cert_persistent : ∀ i, Persistent (certificate i)}.
  Local Existing Instance cert_persistent.
  Variable encode : nat → Z.

  Definition certified_prefix (n : nat) : vProp Σ :=
    (∀ i : nat, ⌜(i < n)%nat⌝ → certificate i)%I.

  Global Instance certified_prefix_persistent n : Persistent (certified_prefix n) := _.

  Lemma certified_prefix_extend n m :
    certified_prefix n -∗
    (∀ i : nat, ⌜(n ≤ i < m)%nat⌝ → certificate i) -∗ certified_prefix m.
  Proof.
    iIntros "Old New" (i Hi). destruct (decide (i < n)%nat).
    - by iApply "Old".
    - iApply "New". iPureIntro. lia.
  Qed.

  Definition bank_interpretation : interpO Σ natProtocol :=
    (λ _ _ _ _ n v, ⌜v = #(encode n)⌝ ∗ certified_prefix n)%I.

  Definition bank_namespace (l : loc) := nroot .@ "bring.bank" .@ l.

  Definition bank_writer l t (n : nat) v γ : vProp Σ :=
    (GPS_iSP_Writer (bank_namespace l) bank_interpretation
                    (bank_interpretation false) l t n v γ).
  Definition bank_reader l t (n : nat) v γ : vProp Σ :=
    (GPS_iSP_Reader (bank_namespace l) bank_interpretation
                    (bank_interpretation false) l t n v γ).

  Lemma bank_init l :
    l ↦ #(encode 0%nat) ={⊤}=∗
    ∃ γ t, bank_writer l t 0%nat #(encode 0%nat) γ ∗ bank_reader l t 0%nat #(encode 0%nat) γ.
  Proof.
    iIntros "l".
    iMod (GPS_iSP_Init (bank_namespace l) bank_interpretation (bank_interpretation false)
           l 0%nat with "l []") as (γ t) "W".
    { iIntros (t γ) "!>". iSplit; first done. iIntros (i Hi). lia. }
    iDestruct (GPS_iSP_SWWriter_Reader with "W") as "#R".
    iExists γ, t. by iFrame "W R".
  Qed.

  Lemma bank_publish l t (old new : nat) v γ tid (advances : (old ≤ new)%nat) :
    {{{ bank_writer l t old v γ ∗ certified_prefix new }}}
      #l <-ʳᵉˡ #(encode new) @ tid; ⊤
    {{{ t', RET #☠; bank_writer l t' new #(encode new) γ }}}.
  Proof.
    iIntros (Φ) "[W #P] Post".
    wp_apply (GPS_iSP_SWWrite (bank_namespace l) bank_interpretation
              (bank_interpretation false) True%I _ AcqRel _ _ new _ #(encode new)
              with "[$W]"); [solve_ndisj|done|done|by right|exact advances|..].
    { iSplitL "".
      - iIntros "!>" (t' Ht) "!>". rewrite /bank_interpretation. by iFrame "P".
      - by iIntros "!> !> $". }
    iIntros (t') "(_ & W & _)". by iApply "Post".
  Qed.

  Lemma bank_acquire l t (seen : nat) v γ tid :
    {{{ bank_reader l t seen v γ }}}
      !ᵃᶜ #l @ tid; ⊤
    {{{ t' (n : nat), RET #(encode n);
        ⌜(seen ≤ n)%nat⌝ ∗ bank_reader l t' n #(encode n) γ ∗ certified_prefix n }}}.
  Proof.
    iIntros (Φ) "#R Post".
    wp_apply (GPS_iSP_Read (bank_namespace l) bank_interpretation
              (bank_interpretation false) (bank_interpretation false l γ)
              with "[$R]"); [solve_ndisj|done|done|by right|..].
    { iIntros "!>" (t' n w Hle) "!>". iSplit; last iSplit; by iIntros "#$". }
    iIntros (t' n w) "(%Hle & R' & %Hw & #P)". subst w.
    iApply ("Post" $! t' n). iFrame "R' P". iPureIntro. exact (proj1 Hle).
  Qed.
  (** With the bank's single writer present, an observed end is bounded by
      its current end, even when their machine encodings have wrapped. *)
  Lemma bank_reader_bounded l tr nr vr tw nw vw γ :
    bank_writer l tw nw vw γ -∗ bank_reader l tr nr vr γ ={⊤}=∗
    ⌜(nr ≤ nw)%nat⌝ ∗ bank_writer l tw nw vw γ.
  Proof.
    iIntros "[W #Inv] #R".
    iMod (GPS_iSP_SWWriter_latest (bank_namespace l) bank_interpretation
          (bank_interpretation false) with "W R") as "[%Hle W]"; first done.
    iModIntro. iSplit; first by iPureIntro; exact (proj1 Hle).
    iFrame "W Inv".
  Qed.

  (** A producer can carry this persistent observation through a later
      release on a different bank. Combining it with the target bank's
      invariant installs the lower bound for a subsequent acquire there. *)
  Definition observed_bank l (n : nat) γ : vProp Σ :=
    (∃ t v, GPS_Reader (Prtcl:=natProtocol) l t n v γ)%I.

  Global Instance observed_bank_persistent l n γ : Persistent (observed_bank l n γ) := _.

  Lemma remember_bank l t n v γ :
    bank_writer l t n v γ -∗ observed_bank l n γ.
  Proof.
    iIntros "[W _]". iExists t, v. by iApply (GPS_SWWriter_Reader with "W").
  Qed.

  Lemma recover_bank_reader l t n v newer γ :
    bank_reader l t n v γ -∗ observed_bank l newer γ -∗
    ∃ t' v', bank_reader l t' newer v' γ.
  Proof.
    iIntros "[_ #Inv] Seen". iDestruct "Seen" as (t' v') "#R".
    iExists t', v'. by iFrame "R Inv".
  Qed.

  (** Different banks can be updated at different times.  Each release carries
      the same certificate, so a reader of the first store already has it
      while later stores are still pending. *)
  Fixpoint publish_banks (banks : list loc) (word : Z) : expr :=
    match banks with
    | nil => Skip
    | l :: rest => (#l <-ʳᵉˡ #word ;; publish_banks rest word)%E
    end.

  Lemma publish_banks_closed banks word : Closed [] (publish_banks banks word).
  Proof. induction banks as [|l rest IH]; simpl; solve_closed. Qed.

  Lemma publish_banks_spec (banks : list (loc * gname)) (n : nat) tid :
    {{{ certified_prefix n ∗
        ([∗ list] p ∈ banks, ∃ t (old : nat) v,
          ⌜(old ≤ n)%nat⌝ ∗ bank_writer p.1 t old v p.2) }}}
      publish_banks (map fst banks) (encode n) @ tid; ⊤
    {{{ RET #☠; [∗ list] p ∈ banks,
        ∃ t, bank_writer p.1 t n #(encode n) p.2 }}}.
  Proof.
    induction banks as [|[l γ] rest IH]; iIntros (Φ) "[#P Owners] Post".
    - simpl. wp_pures. by iApply "Post".
    - rewrite big_sepL_cons. iDestruct "Owners" as "[Owner Rest]".
      iDestruct "Owner" as (t old v) "[%Hle W]". simpl.
      pose proof (publish_banks_closed (map fst rest) (encode n)).
      iApply (wp_bind [SeqCtx (publish_banks (map fst rest) (encode n))]); first done.
      iApply (bank_publish l t old n v γ tid Hle with "[$W $P]"). iNext.
      iIntros (t') "W". simpl. wp_seq.
      wp_apply (IH with "[$Rest $P]").
      iIntros "Rest". iApply "Post". iFrame "Rest". by iExists t'.
  Qed.

End prefix.

(** One exclusive token is assigned to each logical handoff.  Its escrow is
    a persistent certificate, including across reuse of a physical slot. *)
Section payload.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !uniqTokG Σ}.
  Implicit Types (γ : gname) (slot : loc) (v : val).

  Definition ticket_escrow γ slot v : vProp Σ := [es UTok γ ⇝ slot ↦ v]%I.
  Global Instance ticket_escrow_persistent γ slot v :
    Persistent (ticket_escrow γ slot v) := _.

  Lemma prepare_ticket γ slot (old v : val) tid :
    {{{ slot ↦ old }}}
      #slot <- v @ tid; ⊤
    {{{ RET #☠; ticket_escrow γ slot v }}}.
  Proof.
    iIntros (Φ) "S Post". iApply wp_fupd. wp_write.
    iMod (escrow_alloc (UTok γ) (slot ↦ v)%I with "[$S]") as "C"; first done.
    by iApply "Post".
  Qed.

  Lemma read_ticket γ slot v tid :
    {{{ UTok γ ∗ ticket_escrow γ slot v }}}
      (let: "slot" := #slot in !"slot") @ tid; ⊤
    {{{ RET v; slot ↦ v }}}.
  Proof.
    iIntros (Φ) "[T #C] Post".
    iMod (escrow_elim with "[] C T") as "S"; [done|..].
    { iIntros "[T1 T2]". by iApply (UTok_unique with "T1 T2"). }
    wp_let. wp_read. by iApply "Post".
  Qed.
End payload.

(** Both directions of ownership transfer for a physical slot.  One escrow
    lets the consumer read a ticket, another lets the producer overwrite it.
    The logical indices can differ while the physical address is the same. *)
Section handoff.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !uniqTokG Σ}.
  Variables (slot : nat → loc) (item : nat → val).
  Variables (read_token reuse_token : nat → gname).

  Definition ready i := ticket_escrow (read_token i) (slot i) (item i).
  Definition retired i := ticket_escrow (reuse_token i) (slot i) (item i).

  Lemma stage_next (i : nat) (old : val) tid :
    {{{ slot i ↦ old ∗ certified_prefix ready i }}}
      #(slot i) <- (item i) @ tid; ⊤
    {{{ RET #☠; certified_prefix ready (S i) }}}.
  Proof.
    iIntros (Φ) "[S #P] Post".
    wp_apply (prepare_ticket (read_token i) with "S").
    iIntros "#C". iApply "Post". iIntros (j Hj).
    destruct (Nat.eq_dec j i) as [->|Hne]; first done.
    iApply "P". iPureIntro. lia.
  Qed.

  Lemma read_cached_and_retire (i end_ : nat) tid (available : (i < end_)%nat) :
    {{{ UTok (read_token i) ∗ certified_prefix ready end_ ∗ certified_prefix retired i }}}
      (let: "slot" := #(slot i) in !"slot") @ tid; ⊤
    {{{ RET item i; certified_prefix retired (S i) }}}.
  Proof.
    iIntros (Φ) "(T & #P & #R) Post". iApply wp_fupd.
    iDestruct ("P" $! i with "[% //]") as "#C".
    wp_apply (read_ticket (read_token i) with "[$T $C]").
    iIntros "S".
    iMod (escrow_alloc (UTok (reuse_token i)) (slot i ↦ item i)%I with "[$S]") as "#D"; first done.
    iModIntro. iApply "Post". iIntros (j Hj).
    destruct (Nat.eq_dec j i) as [->|Hne]; first done.
    iApply "R". iPureIntro. lia.
  Qed.

  Lemma reuse_slot (prev next end_ : nat) tid
      (released : (prev < end_)%nat) (same_slot : slot prev = slot next) :
    {{{ UTok (reuse_token prev) ∗ certified_prefix retired end_ ∗ certified_prefix ready next }}}
      (let: "slot" := #(slot next) in "slot" <- (item next)) @ tid; ⊤
    {{{ RET #☠; certified_prefix ready (S next) }}}.
  Proof.
    iIntros (Φ) "(T & #R & #P) Post".
    iDestruct ("R" $! prev with "[% //]") as "#C".
    iMod (escrow_elim with "[] C T") as "S"; [done|..].
    { iIntros "[T1 T2]". by iApply (UTok_unique with "T1 T2"). }
    wp_let. iEval (rewrite same_slot) in "S".
    wp_apply (stage_next next (item prev) with "[$S $P]").
    iIntros "Pnew". by iApply "Post".
  Qed.
End handoff.
