From stdpp Require Import list_numbers.
From iris.bi Require Import big_op.
From iris.proofmode Require Import proofmode.
From gpfsl.logic Require Import proofmode.
From gpfsl.gps Require Import surface_iSP protocols.
From gpfsl.examples Require Import uniq_token.
From Bring.SPSC Require Import BankGeometry BankProtocol GuardedRead ProducerSnapshots
                              Reclamation EndpointInit.
Require Import iris.prelude.options.

(** Every iteration selects a distinct valid bank index. Mapping indices
    to physical handles preserves sub-multisets, even when no injectivity
    assumption about the address or ghost-name functions is available. *)
Lemma batch_targets_submseteq stride banks address name start count :
  (0 < banks)%Z →
  batch_targets stride banks address name start count ⊆+ publication_banks banks address name.
Proof.
  intros Hb.
  set (steps := loop_banks stride banks (Z.of_nat start) (Z.of_nat count)).
  set (key := λ j : nat, ((Z.of_nat start / stride + Z.of_nat j) mod banks)%Z).
  set (handle := λ k : Z, (address k, name k)).
  change ((handle ∘ key) <$> seq 0 (Z.to_nat steps) ⊆+ handle <$> bank_keys banks).
  rewrite list_fmap_compose. apply fmap_submseteq, NoDup_submseteq.
  - apply NoDup_fmap_2_strong; last apply NoDup_seq.
    intros x y Hx Hy Heq. apply elem_of_seq in Hx, Hy.
    apply Nat2Z.inj. eapply (batch_bank_indices_unique stride banks
      (Z.of_nat start) (Z.of_nat count)); [exact Hb|fold steps; lia|fold steps; lia|exact Heq].
  - intros k [j [-> Hmem]]%elem_of_list_fmap.
    apply bank_keys_member. unfold key. by apply Z.mod_pos_bound.
Qed.

Section owners.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ}.
  Variables (certificate : nat → vProp Σ) (encode : nat → Z).

  Local Lemma writers_weaken pubs (start end_ : nat) :
    (start ≤ end_)%nat →
    publication_writers pubs certificate encode start -∗
    publication_writers pubs certificate encode end_.
  Proof.
    iIntros (Hbound) "Old". iApply (big_sepL_mono with "Old").
    iIntros (i p Hin) "W". iDestruct "W" as (t n v Hle) "W".
    iExists t, n, v. iFrame. iPureIntro. lia.
  Qed.

  (** Temporarily borrow precisely the writers needed for this loop. The
      continuation closes over every untouched bank and restores the full
      array when the updated writers are returned. *)
  Lemma borrow_target_writers pubs targets (start end_ : nat) :
    targets ⊆+ pubs → (start ≤ end_)%nat →
    publication_writers pubs certificate encode start -∗
    publication_writers targets certificate encode end_ ∗
    (written_banks certificate encode targets end_ -∗
     publication_writers pubs certificate encode end_).
  Proof.
    intros Hsub Hle. destruct (submseteq_Permutation _ _ Hsub) as [rest Hperm].
    rewrite /publication_writers Hperm !big_sepL_app.
    iIntros "[Used Other]". iSplitL "Used".
    - by iApply (writers_weaken with "Used").
    - iIntros "New". iSplitL "New"; last by iApply (writers_weaken with "Other").
      iApply (big_sepL_mono with "New"). iIntros (i p Hin) "W".
      iDestruct "W" as (t) "W". iExists t, end_, #(encode end_). by iFrame.
  Qed.
End owners.

Section repeatable.
  Local Set Default Proof Using "All".
  Context `{!noprolG Σ, !gpsG Σ natProtocol, !atomicG Σ, !uniqTokG Σ}.
  Variables (stride banks capacity modulus : Z) (address : Z → loc) (name : Z → gname).
  Variable payload : nat → vProp Σ.
  Context {payload_persistent : ∀ i, Persistent (payload i)}.
  Local Existing Instance payload_persistent.

  Let encode (n : nat) := (Z.of_nat n mod modulus)%Z.
  Let index (i : nat) := bank_index stride banks (Z.of_nat i).
  Let bank_at i := address (index i).
  Let bank_name i := name (index i).
  Let cert := publication_certificate capacity bank_at bank_name payload.
  Let completed := completed_observations stride banks address name.
  Let owners := publication_writers (publication_banks banks address name) cert encode.

  Lemma publish_with_all_writers (start count : nat) tid :
    (0 < stride)%Z → (0 < banks)%Z → (stride * banks ≤ capacity)%Z →
    (Z.of_nat count ≤ capacity)%Z →
    let targets := batch_targets stride banks address name start count in
    let end_ := (start + count)%nat in
    {{{ completed start ∗ (∀ i : nat, observed_bank (bank_at i) 0 (bank_name i)) ∗
        certified_prefix payload end_ ∗ certified_prefix cert start ∗ owners start }}}
      publish_banks (map fst targets) (encode end_) @ tid; ⊤
    {{{ RET #☠; owners end_ ∗ completed end_ ∗ certified_prefix cert end_ }}}.
  Proof.
    intros Hs Hb Hcycle Hsize targets end_. iIntros (Φ) "(#Past & #Init & #Ready & #Old & W) Post".
    iDestruct (borrow_target_writers cert encode _ targets start end_ with "W") as "[Used Restore]".
    { by apply batch_targets_submseteq. } { unfold end_. lia. }
    wp_apply (publish_prepared_with stride banks capacity modulus address name payload start count tid
      Hs Hb Hcycle Hsize with "[$Past $Init $Ready $Old $Used]").
    iIntros "(Used & #Done & #Prefix)". iApply "Post". iFrame "Done Prefix".
    by iApply "Restore".
  Qed.
End repeatable.
