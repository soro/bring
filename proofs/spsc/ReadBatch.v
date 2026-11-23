From Coq Require Import Lia ZArith.
From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols escrows.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol TicketSupply Reclamation.

Require Import iris.prelude.options.

(** Once [prepare_read] has obtained a prefix, the requested span ends at
    that prefix or the physical ring end, whichever comes first. A reclamation
    segment does not constrain its length. *)
Definition readable_count (capacity requested begin published : nat) :=
  Nat.min requested (Nat.min (published - begin) (capacity - begin mod capacity)).

Lemma readable_count_bounds capacity requested begin published :
  (0 < capacity)%nat → (begin ≤ published)%nat →
  let count := readable_count capacity requested begin published in
  (count ≤ requested ∧ begin + count ≤ published ∧
   begin mod capacity + count ≤ capacity)%nat.
Proof.
  intros Hc Hpos. unfold readable_count.
  pose proof (Nat.mod_upper_bound begin capacity ltac:(lia)). lia.
Qed.

Lemma readable_address capacity requested begin published offset :
  (0 < capacity)%nat → (offset < readable_count capacity requested begin published)%nat →
  ((begin + offset) mod capacity = begin mod capacity + offset)%nat.
Proof.
  intros Hc Ho. unfold readable_count in Ho.
  pose proof (Nat.mod_upper_bound begin capacity ltac:(lia)) as Hmod.
  rewrite -Nat.add_mod_idemp_l; last lia. apply Nat.mod_small. lia.
Qed.

Section borrow.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !uniqTokG Σ, !ticketSupplyG Σ}.
  Variables (slot : nat → loc) (item : nat → val).
  Variables (readγ reuseγ : gname).
  Let ready_at i := dynamic_slot readγ i (slot i) (item i).
  Let retired_at i := dynamic_slot reuseγ i (slot i) (item i).

  Definition span_cells begin count : vProp Σ :=
    ([∗ list] i ∈ seq begin count, slot i ↦ item i)%I.
  (** Opening every ready escrow advances one endpoint supply through precisely
      the borrowed span. Its ordinary points-to permissions carry the values. *)
  Lemma borrow_span begin count published :
    (begin + count ≤ published)%nat →
    certified_prefix ready_at published -∗
    supply_tail readγ begin ={⊤}=∗
      supply_tail readγ (begin + count) ∗ ▷ span_cells begin count.
  Proof.
    revert begin. induction count as [|count IH]; iIntros (begin Hbound) "#Ready Tail".
    - rewrite Nat.add_0_r. iModIntro. iFrame "Tail". rewrite /span_cells /=. by iNext.
    - iDestruct ("Ready" $! begin with "[%]") as "#Take"; first lia.
      iMod (claim_dynamic with "Tail Take") as "[Tail Escrow]".
      iDestruct "Escrow" as (η) "[Token #Permit]".
      iMod (escrow_elim with "[] Permit Token") as "Cell"; [done|..].
      { iIntros "[T1 T2]". by iApply (UTok_unique with "T1 T2"). }
      iMod (IH (S begin) with "Ready Tail") as "[Tail Cells]"; first lia.
      replace (begin + S count)%nat with (S begin + count)%nat by lia.
      iModIntro. iFrame "Tail". iNext. rewrite /span_cells /=. iFrame.
  Qed.

  (** Restoring the entire borrow after the callback builds the retired
      prefix one ticket at a time, without touching the reclamation cursor. *)
  Lemma retire_span begin count :
    certified_prefix retired_at begin -∗ span_cells begin count ={⊤}=∗
    certified_prefix retired_at (begin + count).
  Proof.
    revert begin. induction count as [|count IH]; iIntros (begin) "#Old Cells".
    - rewrite Nat.add_0_r. by iFrame "Old".
    - iDestruct "Cells" as "[Cell Rest]".
      iMod (escrow_dynamic reuseγ begin with "Cell") as "#R".
      iAssert (certified_prefix retired_at (S begin)) as "#Next".
      { iIntros (j Hj). destruct (Nat.eq_dec j begin) as [->|Hne]; first done.
        iApply "Old". iPureIntro. lia. }
      replace (begin + S count)%nat with (S begin + count)%nat by lia.
      iApply (IH with "Next Rest").
  Qed.

  (** [callback] is a closed client computation specialized to the concrete
      span. Its specification returns all cell permissions, so its reads
      finish before retirement. The initial pure step models entering it. *)
  Lemma consume_borrow begin count published (callback : expr) (P Q : vProp Σ) tid :
    Closed [] callback → (begin + count ≤ published)%nat →
    ({{{ span_cells begin count ∗ P }}} callback @ tid; ⊤
     {{{ RET #☠; span_cells begin count ∗ Q }}}) →
    {{{ certified_prefix ready_at published ∗ certified_prefix retired_at begin ∗
        supply_tail readγ begin ∗ P }}}
      (Skip ;; callback) @ tid; ⊤
    {{{ RET #☠; supply_tail readγ (begin + count) ∗ certified_prefix retired_at (begin + count) ∗ Q }}}.
  Proof.
    intros Hclosed Hbound Hcb. iIntros (Φ) "(#Ready & #Old & Tail & P) Post".
    iMod (borrow_span with "Ready Tail") as "[Tail Cells]"; first exact Hbound.
    wp_pures. iApply wp_fupd. wp_apply (Hcb with "[$Cells $P]").
    iIntros "[Cells Q]". iMod (retire_span with "Old Cells") as "New".
    iModIntro. iApply "Post". iFrame.
  Qed.
End borrow.

(** One concrete callback reads every cell in order and copies it to the
    corresponding caller-owned destination. *)
Fixpoint copy_span (slot output : nat → loc) (begin count : nat) : expr :=
  match count with
  | O => Skip
  | S rest => (#(output begin) <- !(#(slot begin)) ;; copy_span slot output (S begin) rest)%E
  end.

Lemma copy_span_closed slot output begin count : Closed [] (copy_span slot output begin count).
Proof. revert begin. induction count as [|n IH]; intros begin; simpl; [solve_closed|]. specialize (IH (S begin)). solve_closed. Qed.

Section copy.
  Context `{!noprolG Σ}.
  Variables (slot output : nat → loc) (item before : nat → val).

  Lemma copy_span_spec begin count tid :
    {{{ span_cells slot item begin count ∗ span_cells output before begin count }}}
      copy_span slot output begin count @ tid; ⊤
    {{{ RET #☠; span_cells slot item begin count ∗ span_cells output item begin count }}}.
  Proof.
    revert begin. induction count as [|count IH]; iIntros (begin Φ) "[Cells Out] Post".
    - simpl. wp_pures. iApply "Post". rewrite /span_cells /=. done.
    - iDestruct "Cells" as "[C Cells]". iDestruct "Out" as "[O Out]".
      simpl. pose proof (copy_span_closed slot output (S begin) count).
      wp_read. wp_write. wp_apply (IH with "[$Cells $Out]").
      iIntros "[Cells Out]". iApply "Post". rewrite /span_cells /=. iFrame.
  Qed.
End copy.

Definition completed_end segment (pos : nat) := (pos / segment * segment)%nat.

Lemma completed_window segment pos :
  (0 < segment)%nat →
  (completed_end segment pos ≤ pos < completed_end segment pos + segment)%nat.
Proof.
  intros Hs. unfold completed_end. pose proof (Nat.div_mod pos segment ltac:(lia)).
  pose proof (Nat.mod_upper_bound pos segment ltac:(lia)). nia.
Qed.

Lemma same_segment_end segment begin finish :
  (0 < segment)%nat → (begin ≤ finish < completed_end segment begin + segment)%nat →
  completed_end segment finish = completed_end segment begin.
Proof.
  intros Hs Hlt. pose proof (completed_window segment begin Hs).
  pose proof (completed_window segment finish Hs). unfold completed_end in *.
  destruct (Nat.lt_trichotomy (begin / segment) (finish / segment)) as [Hl|[He|Hg]]; nia.
Qed.

Definition cursor_word (modulus : Z) (n : nat) := (Z.of_nat n mod modulus)%Z.

(** Both the physical slot mask and the segment mask have a power-of-two
    period dividing the machine modulus. *)
Lemma wrapped_residue modulus size pos :
  (0 < size)%Z → (0 < modulus)%Z → (size | modulus)%Z →
  ((pos mod modulus) mod size = pos mod size)%Z.
Proof.
  intros Hs Hm [q Hmultiple].
  pose proof (Z.div_mod pos modulus ltac:(lia)) as E.
  replace pos with (pos mod modulus + (pos / modulus * q) * size)%Z at 2
    by (rewrite Hmultiple in E |- *; nia).
  by rewrite Z.mod_add; last lia.
Qed.

Lemma machine_batch_count modulus bits capacity requested begin published :
  (0 ≤ bits)%Z → Z.of_nat capacity = (2^bits)%Z →
  (Z.of_nat capacity | modulus)%Z → (0 < modulus)%Z →
  (begin ≤ published)%nat → (Z.of_nat (published - begin) < modulus)%Z →
  Z.of_nat (readable_count capacity requested begin published) =
    Z.min (Z.of_nat requested)
      (Z.min ((cursor_word modulus published - cursor_word modulus begin) mod modulus)
        (Z.of_nat capacity - Z.land (cursor_word modulus begin) (2^bits-1)))%Z.
Proof.
  intros Hb Hsize Hmultiple Hm Hpos Hwindow.
  have Hpositive : (0 < Z.of_nat capacity)%Z by (rewrite Hsize; apply Z.pow_pos_nonneg; lia).
  have Hroom := Nat.mod_upper_bound begin capacity ltac:(lia).
  unfold readable_count, cursor_word. rewrite !Nat2Z.inj_min.
  rewrite !Nat2Z.inj_sub; [|lia|lia]. rewrite Nat2Z.inj_mod.
  rewrite forward_distance_exact; last lia.
  replace (2^bits-1)%Z with (Z.ones bits) by (rewrite Z.ones_equiv; done).
  rewrite Z.land_ones; last done. rewrite -Hsize.
  by rewrite (wrapped_residue modulus (Z.of_nat capacity)).
Qed.

Lemma machine_completed_end modulus bits segment finish :
  (0 ≤ bits)%Z → Z.of_nat segment = (2^bits)%Z →
  (Z.of_nat segment | modulus)%Z → (0 < modulus)%Z →
  Z.land (cursor_word modulus finish) (Z.lnot (2^bits-1)) =
    cursor_word modulus (completed_end segment finish).
Proof.
  intros Hb Hseg Hmultiple Hm. set (s := Z.of_nat segment). set (pos := Z.of_nat finish).
  have Hs : (0 < s)%Z by (unfold s; rewrite Hseg; apply Z.pow_pos_nonneg; lia).
  unfold cursor_word, completed_end. rewrite Nat2Z.inj_mul Nat2Z.inj_div. fold s pos.
  replace (2^bits-1)%Z with (Z.ones bits) by (rewrite Z.ones_equiv; done).
  rewrite -Z.ldiff_land Z.ldiff_ones_r; last done.
  rewrite Z.shiftl_mul_pow2; last done. rewrite Z.shiftr_div_pow2; last done.
  rewrite -Hseg. fold s.
  set (w := (pos mod modulus)%Z).
  have Er : (w mod s = pos mod s)%Z by (apply wrapped_residue; done).
  pose proof (Z.div_mod pos s ltac:(lia)) as Ea.
  pose proof (Z.div_mod w s ltac:(lia)) as Ew.
  replace (pos / s * s)%Z with (pos - pos mod s)%Z by nia.
  rewrite -Zminus_mod_idemp_l.
  pose proof (Z.mod_pos_bound pos modulus Hm) as Hword.
  pose proof (Z.mod_pos_bound w s Hs) as Hrem.
  have Hq : (0 ≤ w / s)%Z by (apply Z.div_pos; [unfold w; lia|lia]).
  fold w. rewrite Z.mod_small; [nia|]. unfold w in *. nia.
Qed.

(** [old] is the last released segment end after a successful preparation.
    Each conditional release follows the entire callback. Both the next
    boundary and the reader position are represented as machine words. *)
Definition finish_borrow (cursor : loc) (segment begin count old : nat) (modulus : Z) : expr :=
  (if: (#(cursor_word modulus (old + segment)) - #(cursor_word modulus begin)) `mod` #modulus
         ≤ #(Z.of_nat count)
   then #cursor <-ʳᵉˡ #(cursor_word modulus (completed_end segment (begin + count))) ;; #(Z.of_nat count)
   else #(Z.of_nat count))%E.

Definition consume_prepared (capacity segment requested begin published old : nat)
    (cursor : loc) (modulus : Z) (callback : expr) : expr :=
  let count := readable_count capacity requested begin published in
  match count with
  | O => (Skip ;; #0)%E
  | S _ => ((Skip ;; callback) ;; finish_borrow cursor segment begin count old modulus)%E
  end.

Section reclamation.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ, !ticketSupplyG Σ}.
  Variables (pubs : list (loc * gname)) (publication : nat → vProp Σ).
  Context {publication_persistent : ∀ i, Persistent (publication i)}.
  Local Existing Instance publication_persistent.
  Variables (slot : nat → loc) (item : nat → val) (readγ reuseγ : gname).
  Variables (capacity segment : nat) (modulus : Z).
  Let word := cursor_word modulus.
  Let ready_at i := dynamic_slot readγ i (slot i) (item i).
  Let retired_at i := dynamic_slot reuseγ i (slot i) (item i).
  Let reclaim := reclaim_ticket pubs retired_at.

  (** A batch may cross several segments after one acquired publication.
      Its one release extends to the last complete segment. If it crosses
      none, the cursor and its single-writer capability stay at [old]. *)
  Lemma finish_borrow_spec source γsrc tr (published begin count old : nat) v
      cursor γcursor tw tid :
    (source,γsrc) ∈ pubs → (0 < segment ≤ capacity)%nat → (Z.of_nat capacity < modulus)%Z →
    old = completed_end segment begin → (begin + count ≤ published)%nat →
    {{{ bank_reader publication word source tr published v γsrc ∗
        certified_prefix retired_at (begin + count) ∗
        bank_writer reclaim word cursor tw old #(word old) γcursor }}}
      finish_borrow cursor segment begin count old modulus @ tid; ⊤
    {{{ tw', RET #(Z.of_nat count);
        let cut := completed_end segment (begin + count) in
        bank_writer reclaim word cursor tw' cut #(word cut) γcursor }}}.
  Proof.
    intros Hin Hs Hmod Hold Hpub. iIntros (Φ) "(#Src & #Retired & W) Post".
    have Hstart := completed_window segment begin ltac:(lia).
    have Hfinish := completed_window segment (begin + count)%nat ltac:(lia).
    have Hdist : ((word (old + segment)%nat - word begin) mod modulus =
                   Z.of_nat (old + segment)%nat - Z.of_nat begin)%Z.
    { apply forward_distance_exact. lia. }
    rewrite /finish_borrow. wp_op. wp_op. wp_op. case_bool_decide as Hcross; wp_if.
    - change ((word (old + segment)%nat - word begin) mod modulus ≤ Z.of_nat count)%Z in Hcross.
      rewrite Hdist in Hcross.
      wp_apply (release_reclaimed pubs publication retired_at word source γsrc tr published
        (begin + count)%nat (completed_end segment (begin + count)) old v cursor γcursor tw
        #(word old) tid with "[$Src $Retired $W]"); [exact Hin|lia|lia|].
      iIntros (tw') "W". wp_pures. by iApply "Post".
    - change (¬ ((word (old + segment)%nat - word begin) mod modulus ≤ Z.of_nat count)%Z) in Hcross.
      rewrite Hdist in Hcross. have Heq := same_segment_end segment begin (begin + count)%nat
        ltac:(lia) ltac:(lia). iApply ("Post" $! tw). by rewrite Heq -Hold.
  Qed.

  (** [published] is the cached prefix returned by preparation. With a zero
      count the callback is skipped and its private precondition is retained.
      A positive count gives the callback exactly the contiguous FIFO range. *)
  Theorem consume_prepared_spec requested begin published old source γsrc tr v cursor γcursor tw
      (callback : expr) (P Q : vProp Σ) tid :
    let count := readable_count capacity requested begin published in
    (source,γsrc) ∈ pubs → (0 < segment ≤ capacity)%nat → (Z.of_nat capacity < modulus)%Z →
    old = completed_end segment begin → (begin ≤ published)%nat → Closed [] callback →
    ({{{ span_cells slot item begin count ∗ P }}} callback @ tid; ⊤
     {{{ RET #☠; span_cells slot item begin count ∗ Q }}}) →
    {{{ bank_reader publication word source tr published v γsrc ∗
        certified_prefix ready_at published ∗ certified_prefix retired_at begin ∗
        supply_tail readγ begin ∗ bank_writer reclaim word cursor tw old #(word old) γcursor ∗ P }}}
      consume_prepared capacity segment requested begin published old cursor modulus callback @ tid; ⊤
    {{{ tw', RET #(Z.of_nat count);
        let finish := (begin + count)%nat in
        let cut := completed_end segment finish in
        supply_tail readγ finish ∗ certified_prefix retired_at finish ∗
        bank_writer reclaim word cursor tw' cut #(word cut) γcursor ∗
        match count with O => P | S _ => Q end }}}.
  Proof.
    intros count Hin Hs Hmod Hold Hpos Hclosed Hcb.
    iIntros (Φ) "(#Src & #Ready & #Old & Tail & W & P) Post".
    have Hbound := readable_count_bounds capacity requested begin published ltac:(lia) Hpos.
    fold count in Hbound. cbn zeta in Hbound. destruct Hbound as (_ & Hreadable & _). rewrite /consume_prepared. fold count.
    destruct count as [|rest] eqn:Hcount.
    - simpl. wp_pures. iApply ("Post" $! tw). rewrite Nat.add_0_r -Hold. by iFrame.
    - set (epilogue := finish_borrow cursor segment begin (S rest) old modulus).
      have Hclose : Closed [] epilogue by (unfold epilogue, finish_borrow; solve_closed).
      iApply (wp_bind [SeqCtx epilogue]); first done.
      iApply (consume_borrow slot item readγ reuseγ begin (S rest) published callback P Q tid
                Hclosed ltac:(lia) Hcb with "[$Ready $Old $Tail $P]").
      iNext. iIntros "(Tail & #Retired & Q)". simpl. wp_seq.
      wp_apply (finish_borrow_spec source γsrc tr published begin (S rest) old v
          cursor γcursor tw tid Hin Hs Hmod Hold ltac:(lia) with "[$Src $Retired $W]").
      iIntros (tw') "W". iApply ("Post" $! tw'). by iFrame.
  Qed.
End reclamation.
