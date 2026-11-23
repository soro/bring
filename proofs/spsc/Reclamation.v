From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankProtocol Capacity.

Require Import iris.prelude.options.

Section reclamation.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variable pubs : list (loc * gname).
  Variables publication retired_at : nat → vProp Σ.
  Context {pub_persistent : ∀ i, Persistent (publication i)}.
  Local Existing Instance pub_persistent.
  Context {retired_persistent : ∀ i, Persistent (retired_at i)}.
  Local Existing Instance retired_persistent.
  Variable encode : nat → Z.

  (** Evidence of the publication from which the consumer obtained permission
      to retire through [n]. The original bank, its ghost identity and its
      absolute end survive reuse of the encoded machine word. *)
  Definition issued_at_least (n : nat) : vProp Σ :=
    (∃ l γ (seen : nat), ⌜(l,γ) ∈ pubs ∧ (n ≤ seen)%nat⌝ ∗ observed_bank l seen γ)%I.
  Global Instance issued_at_least_persistent n : Persistent (issued_at_least n) := _.

  Definition reclaim_ticket j : vProp Σ := (retired_at j ∗ issued_at_least (S j))%I.
  Global Instance reclaim_ticket_persistent j : Persistent (reclaim_ticket j) := _.

  (** The reader has completed its borrow through [consumed] and can release
      an earlier segment boundary. A single acquired publication for the end
      of the borrow justifies the issued bound for every retired ticket. *)
  Lemma release_reclaimed l γpub tr (acquired consumed released old : nat) v
      cursor γcursor tw w tid :
    (l,γpub) ∈ pubs → (old ≤ released)%nat → (released ≤ consumed ≤ acquired)%nat →
    {{{ bank_reader publication encode l tr acquired v γpub ∗
        certified_prefix retired_at consumed ∗
        bank_writer reclaim_ticket encode cursor tw old w γcursor }}}
      #cursor <-ʳᵉˡ #(encode released) @ tid; ⊤
    {{{ tw', RET #☠; bank_writer reclaim_ticket encode cursor tw' released #(encode released) γcursor }}}.
  Proof.
    iIntros (Hin Hadv Hread Φ) "(#[Seen _] & #Retired & Writer) Post".
    iAssert (certified_prefix reclaim_ticket released) as "#Cut".
    { iIntros (j Hj). iSplit.
      - iApply "Retired". iPureIntro. lia.
      - iExists l, γpub, acquired. iSplit; first (iPureIntro; split; [done|lia]).
        iExists tr, v. done. }
    wp_apply (bank_publish reclaim_ticket encode cursor tw old released w γcursor tid
                Hadv with "[$Writer $Cut]"). by iIntros (?) "W"; iApply "Post".
  Qed.

  (** While the producer refreshes, it still owns the unique writer for
      every publication bank. A stale publication may have a smaller end. *)
  Definition publication_writers (issued : nat) : vProp Σ :=
    ([∗ list] p ∈ pubs, ∃ t (end_ : nat) v, ⌜(end_ ≤ issued)%nat⌝ ∗
       bank_writer publication encode p.1 t end_ v p.2)%I.

  Lemma sample_within_issued (n issued : nat) :
    publication_writers issued -∗ certified_prefix reclaim_ticket n ={⊤}=∗
    ⌜(n ≤ issued)%nat⌝ ∗ publication_writers issued.
  Proof.
    iIntros "Owners #Prefix". destruct n as [|j].
    - iModIntro. iFrame. iPureIntro. lia.
    - iDestruct ("Prefix" $! j with "[%]") as "[_ Bound]"; first lia.
      iDestruct "Bound" as (l γ seen [Hin Hseen]) "Snap".
      iDestruct "Snap" as (tr vr) "#R".
      destruct (elem_of_list_lookup_1 pubs _ Hin) as [k Hlookup].
      iDestruct (big_sepL_lookup_acc _ _ k _ Hlookup with "Owners") as "[Owner Rest]".
      iDestruct "Owner" as (tw end_ vwend Hend) "[SW #Inv]".
      iAssert (bank_reader publication encode l tr seen vr γ) as "#Reader".
      { iFrame "R Inv". }
      iMod (bank_reader_bounded publication encode l tr seen vr tw end_ vwend γ
              with "[$SW $Inv] Reader") as "[%Horder SW]".
      iModIntro. iSplit; first (iPureIntro; lia). iApply "Rest".
      iExists tw, end_, vwend. by iFrame.
  Qed.
End reclamation.

(** The scalar writer compares the encoded limit with its position, including
    when the refreshed limit wraps to zero. A failed poll still caches the
    loaded limit. *)
Definition refresh_grant (cursor limit : loc) (pos_word capacity modulus : Z) : expr :=
  (let: "grant" := !ᵃᶜ #cursor in
   let: "limit" := ("grant" + #capacity) `mod` #modulus in
   #limit <- "limit" ;;
   if: "limit" = #pos_word then #false else #true)%E.

Section refresh_grant.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variable pubs : list (loc * gname).
  Variables publication retired_at : nat → vProp Σ.
  Context {pub_persistent : ∀ i, Persistent (publication i)}.
  Local Existing Instance pub_persistent.
  Context {retired_persistent : ∀ i, Persistent (retired_at i)}.
  Local Existing Instance retired_persistent.
  Variables (capacity : nat) (modulus : Z).
  Let word (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let reclaim := reclaim_ticket pubs retired_at.

  Lemma refresh_grant_spec cursor limit γ t (old next : nat) v tid :
    (0 < Z.of_nat capacity < modulus)%Z → next = (old + capacity)%nat →
    {{{ bank_reader reclaim word cursor t old v γ ∗
        publication_writers pubs publication word next ∗ limit ↦ #(word next) }}}
      refresh_grant cursor limit (word next) (Z.of_nat capacity) modulus @ tid; ⊤
    {{{ t' (n : nat) (ok : bool), RET #ok;
        ⌜(old ≤ n ≤ next)%nat ∧ (if ok then (old < n)%nat else n = old)⌝ ∗
        bank_reader reclaim word cursor t' n #(word n) γ ∗
        certified_prefix reclaim n ∗ certified_prefix retired_at n ∗
        publication_writers pubs publication word next ∗ limit ↦ #(word (n + capacity)%nat) }}}.
  Proof.
    iIntros (Hcap Hnext Φ) "(#Reader & Owners & Limit) Post".
    rewrite /refresh_grant. wp_apply (bank_acquire reclaim word with "Reader").
    iIntros (t' n) "(%Hmon & #Reader' & #Reclaimed)".
    iMod (sample_within_issued pubs publication retired_at word n next
            with "Owners Reclaimed") as "[%Hupper Owners]".
    iAssert (certified_prefix retired_at n) as "#Past".
    { iIntros (j Hj). iDestruct ("Reclaimed" $! j with "[% //]") as "[$ _]". }
    have [_ Htest] := writer_cached_room modulus (Z.of_nat capacity) (Z.of_nat next) (Z.of_nat n)
                    Hcap ltac:(lia).
    have Elimit : ((word n + Z.of_nat capacity) mod modulus = word (n + capacity)%nat)%Z.
    { rewrite /word Nat2Z.inj_add Z.add_mod_idemp_l; [done|lia]. }
    wp_let. wp_op. wp_op. wp_let. wp_write. wp_op.
    case_bool_decide as Heq; wp_if.
    - iApply ("Post" $! t' n false). rewrite Elimit. iFrame "Reader' Reclaimed Past Owners Limit".
      iPureIntro. split; first lia. unfold word in Elimit, Heq. rewrite Elimit Nat2Z.inj_add in Heq.
      destruct (lt_dec old n) as [Hmore|?]; last lia.
      exfalso. apply (proj2 Htest); [lia|congruence].
    - iApply ("Post" $! t' n true). rewrite Elimit. iFrame "Reader' Reclaimed Past Owners Limit".
      iPureIntro. split; first lia. destruct (Nat.eq_dec old n) as [<-|?]; last lia.
      exfalso. apply Heq. rewrite Elimit -Hnext. done.
  Qed.
End refresh_grant.

Definition refresh_reuse (cursor limit slot : loc) (pos_word capacity modulus : Z) (new : val) : expr :=
  (if: refresh_grant cursor limit pos_word capacity modulus then
     (let: "slot" := #slot in "slot" <- new) ;; #true
   else #false)%E.

Section refresh_reuse.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ}.
  Variable pubs : list (loc * gname).
  Variable publication : nat → vProp Σ.
  Context {pub_persistent : ∀ i, Persistent (publication i)}.
  Local Existing Instance pub_persistent.
  Variables (slot : nat → loc) (item : nat → val) (read_token reuse_token : nat → gname).
  Variables (capacity : nat) (modulus : Z).
  Let word (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let ready_at := ready slot item read_token.
  Let retired_at := retired slot item reuse_token.
  Let reclaim := reclaim_ticket pubs retired_at.

  Lemma refresh_reuse_spec cursor limit γ t (old next : nat) v tid :
    (0 < Z.of_nat capacity < modulus)%Z → next = (old + capacity)%nat →
    slot old = slot next →
    {{{ bank_reader reclaim word cursor t old v γ ∗
        publication_writers pubs publication word next ∗ limit ↦ #(word next) ∗
        UTok (reuse_token old) ∗ certified_prefix ready_at next }}}
      refresh_reuse cursor limit (slot next) (word next) (Z.of_nat capacity) modulus (item next) @ tid; ⊤
    {{{ t' (n : nat) (ok : bool), RET #ok;
        ⌜(old ≤ n ≤ next)%nat ∧ (if ok then (old < n)%nat else n = old)⌝ ∗
        bank_reader reclaim word cursor t' n #(word n) γ ∗ certified_prefix reclaim n ∗
        publication_writers pubs publication word next ∗ limit ↦ #(word (n + capacity)%nat) ∗
        (if ok then certified_prefix ready_at (S next)
         else UTok (reuse_token old) ∗ certified_prefix ready_at next) }}}.
  Proof.
    iIntros (Hcap Hnext Hslot Φ) "(#Reader & Owners & Limit & Token & #Ready) Post".
    rewrite /refresh_reuse.
    wp_apply (refresh_grant_spec pubs publication retired_at capacity modulus
                cursor limit γ t old next v tid Hcap Hnext with "[$Reader $Owners $Limit]").
    iIntros (t' n ok) "(%Hbounds & #Reader' & #Reclaimed & #Past & Owners & Limit)".
    destruct ok; wp_if.
    - wp_apply (reuse_slot slot item read_token reuse_token old next n tid (proj2 Hbounds) Hslot
                  with "[$Token $Past $Ready]").
      iIntros "#Ready'". wp_seq. iApply ("Post" $! t' n true).
      by iFrame "Reader' Reclaimed Owners Limit Ready'".
    - iApply ("Post" $! t' n false). by iFrame "Reader' Reclaimed Owners Limit Token Ready".
  Qed.
End refresh_reuse.

(** Scalar consumption defers release until the next operation or an explicit
    release call. Its test compares machine words and advances the private
    segment end only when a complete segment has been consumed. *)
Definition release_if_complete (cursor boundary : loc) (pos_word step modulus : Z) : expr :=
  (if: !#boundary = #pos_word then
     #cursor <-ʳᵉˡ #pos_word ;; #boundary <- ((#pos_word + #step) `mod` #modulus)
   else #☠)%E.

Section release_if_complete.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variable pubs : list (loc * gname).
  Variables publication retired_at : nat → vProp Σ.
  Context {pub_persistent : ∀ i, Persistent (publication i)}.
  Local Existing Instance pub_persistent.
  Context {retired_persistent : ∀ i, Persistent (retired_at i)}.
  Local Existing Instance retired_persistent.
  Variables (segment : nat) (modulus : Z).
  Let word (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let reclaim := reclaim_ticket pubs retired_at.

  Lemma release_if_complete_spec l γpub tr (acquired old pos : nat) v
      cursor γcursor tw boundary tid :
    (l,γpub) ∈ pubs → (0 < Z.of_nat segment < modulus)%Z →
    (old ≤ pos ≤ old + segment)%nat → (pos ≤ acquired)%nat →
    {{{ bank_reader publication word l tr acquired v γpub ∗ certified_prefix retired_at pos ∗
        bank_writer reclaim word cursor tw old #(word old) γcursor ∗
        boundary ↦ #(word (old + segment)%nat) }}}
      release_if_complete cursor boundary (word pos) (Z.of_nat segment) modulus @ tid; ⊤
    {{{ tw' (new : nat), RET #☠;
        ⌜new = (if decide (pos = (old + segment)%nat) then pos else old)⌝ ∗
        bank_writer reclaim word cursor tw' new #(word new) γcursor ∗
        boundary ↦ #(word (new + segment)%nat) }}}.
  Proof.
    iIntros (Hin Hseg Hcut Hacq Φ) "(#Reading & #Retired & Writer & Boundary) Post".
    have [_ Htest] := writer_cached_room modulus (Z.of_nat segment) (Z.of_nat pos) (Z.of_nat old)
                        Hseg ltac:(lia).
    rewrite /release_if_complete. wp_read. wp_op. case_bool_decide as Heq; wp_if.
    - assert (Hfull : pos = (old + segment)%nat).
      { destruct (Nat.eq_dec pos (old + segment)%nat) as [He | Hne]; first done.
        exfalso. apply (proj2 Htest); [lia|]. unfold word in Heq.
        rewrite Nat2Z.inj_add in Heq. congruence. }
      wp_apply (release_reclaimed pubs publication retired_at word l γpub tr acquired pos pos old v
                  cursor γcursor tw #(word old) tid Hin ltac:(lia) ltac:(lia)
                  with "[$Reading $Retired $Writer]").
      iIntros (t') "Writer". wp_seq. wp_op. wp_op. wp_write.
      iApply ("Post" $! t' pos). case_decide; last done.
      iFrame "Writer". iSplit; first done.
      by rewrite /word Nat2Z.inj_add Z.add_mod_idemp_l; [iFrame|lia].
    - assert (Hpartial : pos ≠ (old + segment)%nat) by (intros ->; done).
      iApply ("Post" $! tw old). case_decide; first done. by iFrame.
  Qed.
End release_if_complete.
