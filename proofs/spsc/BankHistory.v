From Coq Require Import ZArith Lia List Sorting.Sorted.
From orc11 Require Import progress.
From Bring.SPSC Require Import BankGeometry Capacity PublicationViews.
Require Import stdpp.options.

Open Scope Z_scope.

Section BankHistory.
  Context `{!LocFacts loc}.
  Variable modulus : Z.

  (** A physical write with its logical batch end. Two writes can carry the
      same word in different counter incarnations. Initialization writes use
      logical end zero. *)
  Record bank_store := {
    store_message : message loc Z;
    store_before : @threadView loc _;
    store_after : @threadView loc _;
    store_order : memOrder;
    store_executed : exists before after : memory loc Z,
      write_step store_before before store_message store_order ∅ store_after after;
    store_end : Z;
    store_end_nonnegative : 0 <= store_end;
    store_word : store_message.(mbase).(mval) = VVal (store_end mod modulus)
  }.

  (** Projection of one producer's execution onto its initialization and bank
      stores, oldest first. Consecutive stores may belong to the same batch. *)
  Definition follows (x y : bank_store) : Prop :=
    store_end x <= store_end y /\ (store_after x).(cur) ⊑ (store_before y).(cur).

  Variable log : list bank_store.
  Hypothesis log_in_order : Sorted follows log.
  Definition occurs (s : bank_store) := List.In s log.

  Lemma follows_transitive : forall x y z, follows x y -> follows y z -> follows x z.
  Proof.
    intros x y z [He Hxy] [He' Hyz]. split; first lia.
    destruct (store_executed y) as (M & M' & Hstep).
    etrans; first exact Hxy. etrans; last exact Hyz.
    apply cur_mono. by eapply write_step_tview_sqsubseteq.
  Qed.

  Lemma writer_order x y :
    occurs x -> occurs y -> store_end x < store_end y ->
    (store_after x).(cur) ⊑ (store_before y).(cur).
  Proof using log_in_order.
    unfold occurs.
    pose proof (Sorted.Sorted_StronglySorted follows_transitive log_in_order) as Hsorted.
    clear log_in_order.
    induction Hsorted as [|s rest Htail IH Hall]; simpl; intros Hx Hy Hlt.
    - contradiction.
    - pose proof (proj1 (List.Forall_forall _ _) Hall) as Hmembers.
      destruct Hx as [<-|Hx], Hy as [<-|Hy].
      + lia.
      + exact (proj2 (Hmembers _ Hy)).
      + destruct (Hmembers _ Hx) as [Hle _]. lia.
      + exact (IH Hx Hy Hlt).
  Qed.

  Lemma bank_timestamp_orders_ends x y :
    occurs x -> occurs y ->
    (store_message x).(mloc) = (store_message y).(mloc) ->
    ((store_message x).(mto) <= (store_message y).(mto))%positive ->
    store_end x <= store_end y.
  Proof using log_in_order.
    intros Hx Hy Hloc Htime. destruct (Z_le_gt_dec (store_end x) (store_end y)) as [Hle|Hgt].
    - exact Hle.
    - destruct (store_executed x) as (Mx & Mx' & Sx).
      destruct (store_executed y) as (My & My' & Sy).
      pose proof (writer_order y x Hy Hx ltac:(lia)) as Horder.
      assert (Hstrict : ((store_message y).(mto) < (store_message x).(mto))%positive).
      { eapply same_bank_stores_strict; [exact Sy | exact Horder | exact Sx | symmetry; exact Hloc]. }
      exfalso. exact (proj1 (Pos.lt_nle _ _) Hstrict Htime).
  Qed.

  Variables stride banks capacity : Z.
  Variable bank_address : Z -> loc.

  (** A complete prefix records the iterations of each finished publish loop.
      The batch carrying the reader to its current position may still be
      publishing to other banks, so it is deliberately outside this prefix. *)
  Inductive completed_prefix : Z -> Prop :=
  | prefix_empty : completed_prefix 0
  | prefix_batch start count :
      completed_prefix start -> 0 < count ->
      (forall i, 0 <= i < loop_banks stride banks start count ->
        exists s, occurs s /\ store_end s = start + count /\
          (store_message s).(mloc) = bank_address ((start / stride + i) mod banks)) ->
      completed_prefix (start + count).

  Lemma prefix_store_for_ticket start p :
    0 < stride -> 0 < banks -> completed_prefix start -> 0 <= p < start ->
    exists s, occurs s /\ p < store_end s <= start /\
      (store_message s).(mloc) = bank_address (bank_index stride banks p).
  Proof.
    intros Hs Hb Hprefix. induction Hprefix as [|a c Hprefix IH Hc Hw]; intros Hp.
    - lia.
    - destruct (Z_lt_ge_dec p a) as [Hlt|Hge].
      + destruct (IH ltac:(lia)) as (s & Hin & Hend & Hloc).
        exists s. repeat split; try assumption; lia.
      + destruct (batch_covers_slot stride banks a c (p-a) Hs Hb ltac:(lia))
          as (i & Hi & Hbank).
        replace (a + (p-a)) with p in Hbank by lia.
        destruct (Hw i Hi) as (s & Hin & Hend & Hloc).
        exists s. rewrite Hend Hloc Hbank. repeat split; try assumption; lia.
  Qed.

  (** A positive acquired frontier may come from a partially published batch.
      The last full rotation before that batch bounds how stale the next poll
      of the target bank can be. *)
  Lemma acquired_sample_lower_bound start marker sample R Mr tr R'
      Rnext Mnext trnext Rnext' :
    0 < stride -> 0 < banks -> stride * banks <= capacity ->
    completed_prefix start -> occurs marker -> occurs sample ->
    start < store_end marker <= start + capacity ->
    store_order marker = AcqRel ->
    read_step R Mr tr (store_message marker) AcqRel R' ->
    R'.(cur) ⊑ Rnext.(cur) ->
    read_step Rnext Mnext trnext (store_message sample) AcqRel Rnext' ->
    (store_message sample).(mloc) = bank_address (bank_index stride banks (store_end marker)) ->
    store_end marker - 2 * capacity <= store_end sample.
  Proof using log_in_order.
    intros Hs Hb Hcycle Hprefix Hmarker Hsample Hbatch Hrelease Hacquire Hreader Hpoll Hloc.
    destruct (previous_same_bank stride banks start (store_end marker) Hs Hb)
      as (p & Hrotation & Hsame).
    destruct (Z_lt_ge_dec p 0) as [Hnegative | Hnonnegative].
    { pose proof (store_end_nonnegative sample). lia. }
    assert (Hp : 0 <= p < start) by lia.
    destruct (prefix_store_for_ticket start p Hs Hb Hprefix Hp)
      as (prior & Hprior & Hbounds & Haddr).
    assert (Eaddr : (store_message prior).(mloc) = (store_message sample).(mloc))
      by (rewrite Haddr Hloc Hsame; reflexivity).
    destruct (store_executed prior) as (Mold & Mold' & Sold).
    destruct (store_executed marker) as (M & M' & Smarker). rewrite Hrelease in Smarker.
    pose proof (writer_order prior marker Hprior Hmarker ltac:(lia)) as Hwriter.
    assert (Htime : ((store_message prior).(mto) <= (store_message sample).(mto))%positive).
    { eapply cross_bank_reread; [exact Sold | exact Hwriter | exact Smarker |
        exact Hacquire | exact Hreader | exact Hpoll | exact Eaddr]. }
    pose proof (bank_timestamp_orders_ends prior sample Hprior Hsample Eaddr Htime).
    lia.
  Qed.

  (** [marker] is the release previously acquired by the reader. [sample] is
      the write read by its next poll. The comparison on the left is exactly
      the test on the returned machine word. *)
  Theorem poll_after_acquired_batch segment start marker sample R Mr tr R'
      Rnext Mnext trnext Rnext' word :
    0 < stride -> 0 < banks -> stride * banks <= capacity -> 3 * capacity < modulus ->
    0 < segment -> completed_prefix start -> occurs marker -> occurs sample ->
    start < store_end marker <= start + capacity ->
    observed_in_window capacity segment (store_end sample) (store_end marker) ->
    store_order marker = AcqRel ->
    read_step R Mr tr (store_message marker) AcqRel R' ->
    R'.(cur) ⊑ Rnext.(cur) ->
    read_step Rnext Mnext trnext (store_message sample) AcqRel Rnext' ->
    (store_message sample).(mloc) = bank_address (bank_index stride banks (store_end marker)) ->
    (store_message sample).(mbase).(mval) = VVal word ->
    (0 < (word - store_end marker mod modulus) mod modulus <= capacity <->
      store_end marker < store_end sample).
  Proof using log_in_order.
    intros Hs Hb Hcycle Hmod Hsegment Hprefix Hmarker Hsample Hbatch Hwindow
      Hrelease Hacquire Hreader Hpoll Hloc Hword.
    assert (Eword : word = store_end sample mod modulus).
    { pose proof (store_word sample). congruence. }
    pose proof (observed_in_window_bound capacity segment _ _ ltac:(nia) Hsegment Hwindow)
      as Hlead.
    rewrite Eword. apply available_iff_forward; [nia | exact Hmod | | exact Hlead].
    eapply acquired_sample_lower_bound; eauto.
  Qed.

  (** Before the reader's first successful poll, its absolute ticket is zero.
      Initialization can be sampled like any other write carrying an end. *)
  Theorem initial_poll segment sample word :
    0 < capacity -> 3 * capacity < modulus -> 0 < segment ->
    observed_in_window capacity segment (store_end sample) 0 ->
    (store_message sample).(mbase).(mval) = VVal word ->
    (0 < (word - 0 mod modulus) mod modulus <= capacity <-> 0 < store_end sample).
  Proof.
    intros Hc Hmod Hsegment Hwindow Hw.
    pose proof (observed_in_window_bound capacity segment _ _ Hc Hsegment Hwindow) as Hlead.
    assert (Eword : word = store_end sample mod modulus).
    { pose proof (store_word sample). congruence. }
    rewrite Eword. apply available_iff_forward; try lia.
    pose proof (store_end_nonnegative sample). lia.
  Qed.
End BankHistory.
