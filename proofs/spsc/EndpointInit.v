From stdpp Require Import list list_numbers.
From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode subj_invariants.
From gpfsl.gps Require Import surface_iSP protocols.
From Bring.SPSC Require Import BankGeometry BankProtocol.

Require Import iris.prelude.options.

Section init.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variable word : nat → Z.

  (** At creation the location has only its initial state. Holding the raw
      invariant outside the namespace lets us choose the final certificate
      after the other banks have received their GPS names. *)
  Local Definition initial_interp : interpO Σ natProtocol :=
    (λ _ _ _ _ n v, ⌜n = 0%nat ∧ v = #(word 0%nat)⌝)%I.

  Local Definition unnamed_protocol l γ : vProp Σ :=
    (∃ t, GPS_SWWriter (Prtcl:=natProtocol) l t 0%nat #(word 0%nat) γ ∗
      GPS_INV initial_interp l (initial_interp false) γ)%I.

  Local Lemma allocate_raw_bank (l : loc) :
    l ↦ #(word 0%nat) ==∗ ∃ γ, unnamed_protocol l γ.
  Proof.
    iIntros "Cell".
    iMod (GPS_SWRaw_Init_vs initial_interp l (initial_interp false) false 0%nat
            with "Cell []") as (γ t) "[W I]"; first done.
    iModIntro. iExists γ,t. iFrame.
  Qed.

  Local Lemma initial_as_prefix (cert : nat → vProp Σ) b l γ t n v :
    initial_interp b l γ t n v ⊢ bank_interpretation cert word b l γ t n v.
  Proof.
    iIntros "%H". destruct H as [-> ->]. iSplit; first done.
    iIntros (i Hi). lia.
  Qed.

  (** All three branches of a GPS history entry satisfy the same zero-state
      predicate at initialization. This conversion happens exactly once,
      before the location's shared invariant is installed. *)
  Local Lemma choose_interpretation cert l γ :
    GPS_INV initial_interp l (initial_interp false) γ -∗
    GPS_INV (bank_interpretation cert word) l (bank_interpretation cert word false) γ.
  Proof.
    rewrite !GPS_INV_eq /GPS_INV_def /gps_inv.
    iDestruct 1 as (μ γs γl ζ tx) "(E & S & A & BE & D & F)".
    iExists μ, γs, γl, ζ, tx. iFrame "E S A F".
    iSplitL "BE".
    - iApply (big_sepM_mono with "BE"). intros t [v V] Ht.
      apply view_at_mono; first done. case_decide; apply initial_as_prefix.
    - iApply (big_sepM_mono with "D"). intros t [v V] Ht.
      apply view_at_mono; first done. case_decide.
      + apply bi.or_mono; apply initial_as_prefix.
      + apply bi.or_mono; [apply initial_as_prefix|apply bi.or_mono; apply initial_as_prefix].
  Qed.
  Variable address : Z → loc.

  Local Lemma allocate_array_names (keys : list Z) :
    NoDup keys →
    ([∗ list] k ∈ keys, address k ↦ #(word 0%nat)) ==∗
    ∃ names : Z → gname, [∗ list] k ∈ keys, unnamed_protocol (address k) (names k).
  Proof.
    induction keys as [|k keys IH]; iIntros (Hunique) "Cells".
    - iModIntro. iExists (λ _ : Z, 1%positive). done.
    - apply NoDup_cons in Hunique as [Hfresh Hunique].
      iDestruct "Cells" as "[Cell Cells]".
      iMod (allocate_raw_bank with "Cell") as (γ) "First".
      iMod (IH Hunique with "Cells") as (tail) "Rest".
      iModIntro. iExists (λ j : Z, if decide (j = k) then γ else tail j).
      rewrite big_sepL_cons decide_True; last done. iFrame "First".
      iApply (big_sepL_mono with "Rest"). intros i j Hin.
      rewrite decide_False; first done. intros ->. apply Hfresh.
      eapply elem_of_list_lookup_2; eauto.
  Qed.

  (** The initial reader handle may be shared with the consumer. The writer
      stays with the producer, who can also retain every initial observation. *)
  Definition initial_bank_reader (cert : nat → vProp Σ) l γ : vProp Σ :=
    (∃ t, bank_reader cert word l t 0%nat #(word 0%nat) γ)%I.

  Local Lemma install_bank cert l γ :
    unnamed_protocol l γ ={⊤}=∗
    (∃ t, bank_writer cert word l t 0%nat #(word 0%nat) γ) ∗
    initial_bank_reader cert l γ ∗ observed_bank l 0%nat γ.
  Proof.
    iDestruct 1 as (t) "[W Raw]".
    iDestruct (GPS_SWWriter_Reader with "W") as "#Obs".
    iMod (subj_inv_alloc (bank_namespace l) ⊤
          (GPS_INV (bank_interpretation cert word) l (bank_interpretation cert word false) γ)
          with "[Raw]") as "#Inv".
    { iNext. by iApply (choose_interpretation with "Raw"). }
    iModIntro. iSplitL "W"; first (iExists t; by iFrame "W Inv").
    iSplit; [iExists t; by iFrame "Obs Inv"|]. iExists t, #(word 0%nat). iFrame "Obs".
  Qed.

  Local Lemma install_array cert names (keys : list Z) :
    ([∗ list] k ∈ keys, unnamed_protocol (address k) (names k)) ={⊤}=∗
    ([∗ list] k ∈ keys, ∃ t, bank_writer cert word (address k) t 0%nat #(word 0%nat) (names k)) ∗
    ([∗ list] k ∈ keys, initial_bank_reader cert (address k) (names k) ∗
                         observed_bank (address k) 0%nat (names k)).
  Proof.
    induction keys as [|k keys IH]; iIntros "Raw".
    { iModIntro. rewrite !big_sepL_nil. iSplit; done. }
    iDestruct "Raw" as "[First Rest]".
    iMod (install_bank cert with "First") as "(W & R & O)".
    iMod (IH with "Rest") as "[Ws Rs]". iModIntro. rewrite !big_sepL_cons. iFrame.
  Qed.

  (** After collecting all GPS names, choose a common interpretation which
      may refer to every bank by name. No ghost names are supplied by callers. *)
  Lemma init_bank_array (keys : list Z) (make_cert : (Z → gname) → nat → vProp Σ) :
    NoDup keys →
    ([∗ list] k ∈ keys, address k ↦ #(word 0%nat)) ={⊤}=∗
    ∃ names : Z → gname,
       ([∗ list] k ∈ keys, ∃ t,
          bank_writer (make_cert names) word (address k) t 0%nat #(word 0%nat) (names k)) ∗
       (∀ k : Z, ⌜k ∈ keys⌝ →
          initial_bank_reader (make_cert names) (address k) (names k) ∗
          observed_bank (address k) 0%nat (names k)).
  Proof.
    iIntros (Hunique) "Cells".
    iMod (allocate_array_names keys Hunique with "Cells") as (names) "Raw".
    iMod (install_array (make_cert names) names keys with "Raw") as "[W Rs]".
    iModIntro. iExists names. iFrame "W".
    iIntros (k Hin). by iApply (big_sepL_elem_of with "Rs").
  Qed.
End init.

(** The finite keys and their concrete addresses. Each bank has its own GPS
    name after initialization. Names on keys outside this range are immaterial. *)
Definition bank_keys (banks : Z) := map Z.of_nat (seq 0 (Z.to_nat banks)).
Definition publication_banks banks (address : Z → loc) (names : Z → gname) :=
  map (λ k : Z, (address k, names k)) (bank_keys banks).

Lemma bank_keys_nodup banks : NoDup (bank_keys banks).
Proof.
  apply NoDup_fmap_2_strong; last apply NoDup_seq. intros i j _ _; lia.
Qed.

Lemma bank_keys_member banks k : k ∈ bank_keys banks ↔ (0 ≤ k < banks)%Z.
Proof.
  rewrite /bank_keys elem_of_list_In in_map_iff. split.
  - intros (i & <- & Hlookup). apply in_seq in Hlookup. lia.
  - intros Hk. exists (Z.to_nat k). split; [apply Z2Nat.id|apply in_seq]; lia.
Qed.

Section publication_array.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variables (stride banks modulus : Z) (address : Z → loc).
  Variable make_cert : (Z → gname) → nat → vProp Σ.
  Let word (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let index (i : nat) := bank_index stride banks (Z.of_nat i).

  (** Initialize from physically zero-valued banks. [make_cert] receives the
      actual bank names before any invariant is installed. Initial reader
      handles and same-bank observations are available at every ticket's bank. *)
  Lemma init_publication_banks :
    (0 < banks)%Z → (0 < modulus)%Z →
    ([∗ list] k ∈ bank_keys banks, address k ↦ #0) ={⊤}=∗
    ∃ names : Z → gname,
       ([∗ list] p ∈ publication_banks banks address names, ∃ t,
          bank_writer (make_cert names) word p.1 t 0%nat #0 p.2) ∗
       (∀ i : nat,
          initial_bank_reader word (make_cert names) (address (index i)) (names (index i))) ∗
       (∀ i : nat, observed_bank (address (index i)) 0%nat (names (index i))).
  Proof.
    iIntros (Hb Hm) "Cells".
    assert (Hword : word 0%nat = 0%Z) by (unfold word; apply Z.mod_0_l; lia).
    iMod (init_bank_array word address (bank_keys banks) make_cert
           (bank_keys_nodup banks) with "[Cells]") as (names) "[W #R]"; first by rewrite Hword.
    iModIntro. iExists names. iSplitL "W".
    { iEval (rewrite Hword) in "W". iEval (rewrite /publication_banks big_sepL_fmap). done. }
    iSplit; iIntros (i);
      iDestruct ("R" $! (index i) with "[%]") as "[R' O]";
      try (apply bank_keys_member; apply Z.mod_pos_bound; done); done.
  Qed.
End publication_array.
