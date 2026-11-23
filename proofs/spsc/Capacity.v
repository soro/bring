From Coq Require Import ZArith Lia List.
Import ListNotations.
Open Scope Z_scope.

(** Absolute tickets. The producer may issue up to [grant + capacity], where
    [grant] is its last acquired reclamation cursor. [releases] lists all the
    values ever published on that cursor, newest first. Initially its value is
    zero. A consume step represents completion of the callback's payload use.
    The upper bound below holds even without restricting how far a read advances,
    so the reader publication test can use it without assuming its own safety. *)
Record window := Window {
  issued : Z;
  consumed : Z;
  grant : Z;
  releases : list Z
}.

Definition initial_window := Window 0 0 0 [0].
Definition segment_floor segment ticket := ticket - ticket mod segment.

Section Capacity.
  Variables capacity segment : Z.
  Hypotheses (Hcapacity : 0 < capacity) (Hsegment : 0 < segment).

  Inductive window_step : window -> window -> Prop :=
  | Issue w count :
      0 < count -> issued w + count <= grant w + capacity ->
      window_step w (Window (issued w + count) (consumed w) (grant w) (releases w))
  | Consume w count :
      0 < count ->
      window_step w (Window (issued w) (consumed w + count) (grant w) (releases w))
  | Release w :
      let full := segment_floor segment (consumed w) in
      hd 0 (releases w) < full ->
      window_step w (Window (issued w) (consumed w) (grant w) (full :: releases w))
  | Refresh w seen :
      issued w = grant w + capacity ->
      In seen (releases w) -> grant w <= seen ->
      window_step w (Window (issued w) (consumed w) seen (releases w)).

  (** Steps from either thread may interleave. A newer reclamation value can
      remain unseen when refreshing, and any number of releases may be skipped. *)
  Inductive window_run (first : window) : window -> Prop :=
  | RunHere : window_run first first
  | RunStep w next : window_run first w -> window_step w next -> window_run first next.

  Definition window_ok w :=
    In (grant w) (releases w) /\
    issued w <= grant w + capacity /\
    (forall end_, In end_ (releases w) -> end_ <= consumed w).

  Lemma preserves_window w next :
    window_ok w -> window_step w next -> window_ok next.
  Proof.
    intros (Hgrant & Hissued & Hreleased) Hstep.
    destruct Hstep; unfold window_ok; simpl in *.
    - auto.
    - repeat split; try assumption. intros end_ Hin. specialize (Hreleased _ Hin). lia.
    - split; [right; assumption |]. split; [assumption |].
      intros end_ [<- | Hin]; [|now apply Hreleased].
      unfold full, segment_floor. pose proof (Z.mod_pos_bound (consumed w) segment Hsegment). lia.
    - repeat split; auto; lia.
  Qed.

  Lemma reachable_window w : window_run initial_window w -> window_ok w.
  Proof.
    induction 1.
    - unfold window_ok, initial_window; simpl. repeat split; auto; try lia.
    - eapply preserves_window; eauto.
  Qed.

  Lemma consumed_monotone first last :
    window_run first last -> consumed first <= consumed last.
  Proof.
    induction 1 as [|w next Hrun IH Hstep]; [lia |]. destruct Hstep; simpl; lia.
  Qed.

  (** An end issued at any earlier point is bounded at a later reader poll.
      The reader can use the bound for an old reads-from witness, irrespective
      of how far behind the latest publication that witness happens to be. *)
  Theorem issued_end_upper_bound at_issue at_poll :
    window_run initial_window at_issue -> window_run at_issue at_poll ->
    issued at_issue <= consumed at_poll + capacity.
  Proof.
    intros Hbefore Hafter.
    destruct (reachable_window _ Hbefore) as (Hgrant & Hissued & Hreleased).
    specialize (Hreleased _ Hgrant). pose proof (consumed_monotone _ _ Hafter). lia.
  Qed.

  (** When reserving [count] consecutive tickets, every reused ticket's
      immediately preceding ring incarnation is strictly below the acquired
      reclamation value, hence already consumed. *)
  Theorem previous_incarnation_released w count t :
    window_run initial_window w ->
    issued w + count <= grant w + capacity ->
    issued w <= t < issued w + count -> capacity <= t ->
    In (grant w) (releases w) /\
    0 <= t - capacity < grant w /\ grant w <= consumed w /\
    (t - capacity) mod capacity = t mod capacity.
  Proof.
    intros Hrun Hlimit Hticket Hreuse.
    destruct (reachable_window _ Hrun) as (Hg & _ & Hr).
    specialize (Hr _ Hg). repeat split; try assumption; try lia.
    replace (t - capacity) with (t + (-1) * capacity) by ring.
    apply Z.mod_add. lia.
  Qed.
End Capacity.

(** The read-from publication carries an end issued on this run. *)
Definition observed_in_window capacity segment seen reader :=
  exists at_issue at_poll,
    window_run capacity segment initial_window at_issue /\
    window_run capacity segment at_issue at_poll /\
    seen = issued at_issue /\ reader = consumed at_poll.

Corollary observed_in_window_bound capacity segment seen reader :
  0 < capacity -> 0 < segment ->
  observed_in_window capacity segment seen reader -> seen <= reader + capacity.
Proof.
  intros Hcapacity Hsegment (at_issue & at_poll & Hprefix & Hsuffix & -> & ->).
  eapply issued_end_upper_bound; eauto.
Qed.

(** The scalar writer tests wrapped positions for inequality; the batch path
    subtracts those same positions. Both agree with the available logical
    window once the previous grant is behind the writer by at most capacity. *)
Lemma writer_cached_room modulus capacity next last_grant :
  0 < capacity < modulus -> last_grant <= next <= last_grant + capacity ->
  let limit := last_grant + capacity in
  (limit mod modulus - next mod modulus) mod modulus = limit - next /\
  (next mod modulus <> limit mod modulus <-> next < limit).
Proof.
  intros Hcap Hpos limit.
  assert (Hroom : 0 <= limit - next < modulus) by (unfold limit; lia).
  assert (Hdist : (limit mod modulus - next mod modulus) mod modulus = limit - next).
  { rewrite <- Zminus_mod. now apply Z.mod_small. }
  split; [assumption |]. split.
  - intros Hneq. destruct (Z.eq_dec next limit); [congruence | lia].
  - intros Hlt Heq. rewrite Heq, Z.sub_diag, Z.mod_0_l in Hdist by lia. lia.
Qed.
