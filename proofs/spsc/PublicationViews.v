(* Physical publication and reclamation in ORC11. The identity of a message
   includes its location and modification timestamp as well as its value. *)
From orc11 Require Import progress.
Require Import stdpp.options.

Section Publication.
  Context `{!LocFacts loc} `{Countable VAL}.
  Implicit Types (marker old observed expected : message loc VAL)
                 (W R : @threadView loc _)
                 (M : memory loc VAL).

  (* Acquiring the very message produced by the release imports everything
     the publishing thread had seen, including the release itself. *)
  Lemma release_acquire_handoff W M marker W' M' R Mr tr R' :
    write_step W M marker AcqRel ∅ W' M' →
    read_step R Mr tr marker AcqRel R' →
    W'.(cur) ⊑ R'.(cur).
  Proof.
    intros [_ Hwrite] [Hread _ _].
    change (default ∅ (Some W'.(cur)) ⊑ R'.(cur)).
    eapply read_helper_view_acq; first exact Hread.
    by eapply write_helper_release_mrel_cur.
  Qed.

  (* With a relaxed load, another bank or a payload address retains precisely
     its previous current-view entry, even if the store was a release. *)
  Lemma relaxed_poll_other_location R M tr observed R' (other : loc) :
    read_step R M tr observed Relaxed R' →
    other ≠ observed.(mloc) →
    R'.(cur) !! other = R.(cur) !! other.
  Proof.
    intros [Hread _ _] Hother. inversion Hread.
    rewrite /= lookup_join lookup_singleton_ne; last done.
    by rewrite right_id_L.
  Qed.

  (* The operational load rule permits an old value only down to the
     timestamp already in the loading thread's current view at this address. *)
  Lemma read_respects_write_floor R M tr observed order R' :
    read_step R M tr observed order R' →
    R.(cur) !!w observed.(mloc) ⊑ Some observed.(mto).
  Proof. intros [Hread _ _]. by inversion Hread. Qed.

  Lemma write_records_timestamp W M old order W' M' :
    write_step W M old order ∅ W' M' →
    Some old.(mto) ⊑ W'.(cur) !!w old.(mloc).
  Proof.
    intros [_ Hwrite]. inversion_clear Hwrite.
    rewrite view_lookup_w_join /=.
    destruct order; rewrite view_lookup_w_insert /=; solve_lat.
  Qed.

  (* A single producer's later store to the same physical bank occupies a
     strictly later point of that bank's modification order, even on wrap. *)
  Lemma same_bank_stores_strict Wold Mold old old_order Wold' Mold'
      W M marker order W' M' :
    write_step Wold Mold old old_order ∅ Wold' Mold' →
    Wold'.(cur) ⊑ W.(cur) →
    write_step W M marker order ∅ W' M' →
    old.(mloc) = marker.(mloc) →
    (old.(mto) < marker.(mto))%positive.
  Proof.
    intros Hold Hlater [_ Hwrite] Hloc.
    have Hseen : Some old.(mto) ⊑ W.(cur) !!w marker.(mloc).
    { rewrite -Hloc. etrans; first exact (write_records_timestamp _ _ _ _ _ _ Hold).
      by apply view_sqsubseteq, Hlater. }
    have Hstrict : Some old.(mto) ⊏ Some marker.(mto).
    { eapply strict_transitive_r; first exact Hseen.
      by eapply write_helper_fresh. }
    by apply Pos.lt_nle, Hstrict.
  Qed.

  (* The marker can be in any bank. The consumer may run other steps before
     polling the bank whose timestamp was carried by the marker. *)
  Lemma acquired_bank_read_floor W M marker W' M' R Mr tr R'
      Rnext Mnext trnext observed order Rnext' (floor : time) :
    write_step W M marker AcqRel ∅ W' M' →
    read_step R Mr tr marker AcqRel R' →
    R'.(cur) ⊑ Rnext.(cur) →
    read_step Rnext Mnext trnext observed order Rnext' →
    Some floor ⊑ W'.(cur) !!w observed.(mloc) →
    (floor ≤ observed.(mto))%positive.
  Proof.
    intros Hwrite Hacquire Hlater Hpoll Hfloor.
    have Hhandoff := release_acquire_handoff _ _ _ _ _ _ _ _ _ Hwrite Hacquire.
    have Hviews : W'.(cur) ⊑ Rnext.(cur) by etrans; eauto.
    change (Some floor ⊑ Some observed.(mto)).
    etrans; last exact (read_respects_write_floor _ _ _ _ _ _ Hpoll).
    etrans; first exact Hfloor. by apply view_sqsubseteq, Hviews.
  Qed.

  (* A poll of a previously written bank can return that store or any later
     modification. No assumption relates the integer values of the stores. *)
  Lemma cross_bank_reread Wold Mold old old_order Wold' Mold'
      W M marker W' M' R Mr tr R' Rnext Mnext trnext observed order Rnext' :
    write_step Wold Mold old old_order ∅ Wold' Mold' →
    Wold'.(cur) ⊑ W.(cur) →
    write_step W M marker AcqRel ∅ W' M' →
    read_step R Mr tr marker AcqRel R' →
    R'.(cur) ⊑ Rnext.(cur) →
    read_step Rnext Mnext trnext observed order Rnext' →
    old.(mloc) = observed.(mloc) →
    (old.(mto) ≤ observed.(mto))%positive.
  Proof.
    intros Hold Hwriter Hwrite Hacquire Hreader Hpoll Hloc.
    eapply acquired_bank_read_floor; [exact Hwrite | exact Hacquire |
      exact Hreader | exact Hpoll |].
    rewrite -Hloc. etrans; first exact (write_records_timestamp _ _ _ _ _ _ Hold).
    have Hprogress : W.(cur) ⊑ W'.(cur).
    { apply cur_mono. by eapply write_step_tview_sqsubseteq. }
    apply view_sqsubseteq. etrans; [apply Hwriter | apply Hprogress].
  Qed.
  (* Inside an owned slot the queue must also prevent later writes. Combining
     that upper bound with the publication floor identifies the payload itself. *)
  Lemma read_protected_slot R M tr expected observed R' :
    Some expected.(mto) ⊑ R.(cur) !!w expected.(mloc) →
    expected ∈ M →
    (∀ m : message loc VAL, m ∈ M → m.(mloc) = expected.(mloc) →
       (m.(mto) ≤ expected.(mto))%positive) →
    read_step R M tr observed NonAtomic R' →
    observed.(mloc) = expected.(mloc) →
    observed = expected.
  Proof.
    intros Hfloor Hstored Hlatest Hpoll Hloc.
    have Hlower : Some expected.(mto) ⊑ Some observed.(mto).
    { etrans; last exact (read_respects_write_floor _ _ _ _ _ _ Hpoll).
      by rewrite Hloc. }
    destruct Hpoll as [_ Hin _].
    have Htime : observed.(mto) = expected.(mto).
    { apply Pos.le_antisym; [by apply Hlatest | exact Hlower]. }
    destruct observed as [l t b], expected as [l' t' b'].
    simpl in Hloc, Htime. subst l' t'.
    change (M !! (l,t) = Some b) in Hin.
    change (M !! (l,t) = Some b') in Hstored.
    congruence.
  Qed.

  (* On the way back, retiring a slot must order a non-atomic payload read
     before the producer overwrites it. ORC11 checks the read IDs as well as
     write timestamps. This lemma transfers one such ID to the producer. *)
  Lemma reclaim_orders_payload_read R M tr observed R'
      Rret Mret marker Rret' Mret' W Mw tw W' :
    read_step R M tr observed NonAtomic R' →
    R'.(cur) ⊑ Rret.(cur) →
    write_step Rret Mret marker AcqRel ∅ Rret' Mret' →
    read_step W Mw tw marker AcqRel W' →
    Some {[tr]} ⊑ W'.(cur) !!nr observed.(mloc).
  Proof.
    intros [Hpayload _ _] Hlater Hrelease Hacquire.
    have Hread : Some {[tr]} ⊑ R'.(cur) !!nr observed.(mloc).
    { inversion Hpayload. rewrite /= view_lookup_nr_join view_lookup_nr_insert /=.
      solve_lat. }
    have Hprogress : Rret.(cur) ⊑ Rret'.(cur).
    { apply cur_mono. by eapply write_step_tview_sqsubseteq. }
    have Hhandoff := release_acquire_handoff _ _ _ _ _ _ _ _ _ Hrelease Hacquire.
    have Hviews : R'.(cur) ⊑ W'.(cur).
    { etrans; first exact Hlater. etrans; eauto. }
    etrans; first exact Hread. by apply view_sqsubseteq, Hviews.
  Qed.
End Publication.

Section ProgramOrder.
  Context `{!LocFacts loc} `{Countable VAL}
          `{!Shift loc} `{!Allocator loc (memory loc VAL)}.

  (* Project one thread's machine steps onto its views. Memory may change
     between two steps while other threads run. The projection is sufficient
     for the program-order hypotheses above. *)
  Definition local_view_step (before after : @threadView loc _) : Prop :=
    ∃ (M : memory loc VAL) S ev ot updates M' S',
      machine_step before M S ev ot updates after M' S'.

  Lemma local_steps_advance before after :
    rtc local_view_step before after → before.(cur) ⊑ after.(cur).
  Proof.
    intros Hsteps. induction Hsteps as [|a b c Hstep _ IH].
    - reflexivity.
    - destruct Hstep as (M & S & ev & ot & updates & M' & S' & Hstep).
      etrans; last exact IH. apply cur_mono. by eapply machine_step_tview_sqsubseteq.
  Qed.
End ProgramOrder.
