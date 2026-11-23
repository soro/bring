From Coq Require Import ZArith Lia List Sorting.Sorted.
From orc11 Require Import progress.
From Bring.SPSC Require Import BankGeometry BankHistory Capacity PublicationViews.
Require Import stdpp.options.

Open Scope Z_scope.

Section BankExecution.
  Context `{!LocFacts loc}.
  Variables (modulus capacity stride banks : Z) (address : Z -> loc).
  Local Notation store := (@bank_store loc _ modulus).
  Local Notation msg := (store_message modulus).
  Local Notation ending := (store_end modulus).
  Local Notation prefix log := (completed_prefix modulus log stride banks address)
    (only parsing).
  Implicit Types (s : store) (log : list store) (M : memory loc Z).

  Inductive phase :=
  | Clearing (i : Z)
  | Idle (start : Z)
  | Publishing (start count i : Z).

  Definition issued_end (p : phase) : Z :=
    match p with Clearing _ => 0 | Idle start => start
               | Publishing start count _ => start + count end.

  Definition target start i := address ((start / stride + i) mod banks).

  (** Each emitted store has a tag fixed by the loop counter. Initialization
      stores can use the order chosen by the endpoint constructor. *)
  Inductive loop_step : phase -> option store -> phase -> Prop :=
  | ClearBank i s :
      0 <= i < banks -> (msg s).(mloc) = address i -> ending s = 0 ->
      loop_step (Clearing i) (Some s) (Clearing (i + 1))
  | OpenQueue : loop_step (Clearing banks) None (Idle 0)
  | StartBatch start count : 0 < count <= capacity ->
      loop_step (Idle start) None (Publishing start count 0)
  | PublishBank start count i s :
      0 <= i < loop_banks stride banks start count ->
      (msg s).(mloc) = target start i -> ending s = start + count ->
      store_order modulus s = AcqRel ->
      loop_step (Publishing start count i) (Some s) (Publishing start count (i + 1))
  | FinishBatch start count :
      loop_step (Publishing start count (loop_banks stride banks start count))
                None (Idle (start + count))
  | BetweenStores p : loop_step p None p.

  Definition append_event log (event : option store) :=
    match event with Some s => log ++ [s] | None => log end.

  (** The projection permits intervening actions on payload and reclamation
      locations. Such actions preserve the physical bank cells, and the
      current view of the single producer can only increase. *)
  Inductive memory_step (W : @threadView loc _) (M : memory loc Z) :
      option store -> @threadView loc _ -> memory loc Z -> Prop :=
  | WriteBank s M' :
      store_before modulus s = W ->
      write_step W M (msg s) (store_order modulus s) ∅ (store_after modulus s) M' ->
      memory_step W M (Some s) (store_after modulus s) M'
  | PreserveBanks W' M' :
      W.(cur) ⊑ W'.(cur) ->
      (forall i t, 0 <= i < banks -> M' !! (address i,t) = M !! (address i,t)) ->
      memory_step W M None W' M'.

  Record snapshot := Snapshot {
    pc : phase;
    producer : @threadView loc _;
    mem : memory loc Z;
    history : list store
  }.

  Inductive execution_step (x : snapshot) : snapshot -> Prop :=
  | Step event p W M :
      loop_step (pc x) event p -> memory_step (producer x) (mem x) event W M ->
      execution_step x (Snapshot p W M (append_event (history x) event)).

  Definition fresh_banks M :=
    forall i t b, 0 <= i < banks -> M !! (address i,t) = Some b ->
      forall word : Z, b.(mval) <> VVal word.

  Definition from_creation x :=
    exists W M, fresh_banks M /\ rtc execution_step (Snapshot (Clearing 0) W M []) x.

  Lemma log_extends x y :
    rtc execution_step x y -> forall s, List.In s (history x) -> List.In s (history y).
  Proof.
    intros Hrun. induction Hrun as [|a b c Hstep _ IH]; first auto.
    intros s Hin. apply IH. destruct Hstep as [[new|] p W M Hloop Hmem]; simpl; auto.
    apply in_or_app. by left.
  Qed.

  Lemma prefix_extend l l' start :
    (forall s, List.In s l -> List.In s l') -> prefix l start -> prefix l' start.
  Proof.
    intros Hinc Hprefix. induction Hprefix as [|a n _ IH Hn Hwritten].
    - constructor.
    - econstructor; eauto. intros i Hi.
      destruct (Hwritten _ Hi) as (s & Hin & Hs & Hl).
      exists s. split; [apply Hinc; exact Hin | auto].
  Qed.

  Definition earlier_loop log s :=
    ending s = 0 \/ exists start,
      prefix log start /\ start < ending s <= start + capacity /\
      store_order modulus s = AcqRel.

  Definition phase_ok log p :=
    match p with
    | Clearing _ => True
    | Idle start => prefix log start
    | Publishing start count i =>
        prefix log start /\ 0 < count <= capacity /\
        forall j, 0 <= j < i -> exists s,
          List.In s log /\ ending s = start + count /\ (msg s).(mloc) = target start j
    end.

  Lemma phase_step_ok p event p' log :
    loop_step p event p' -> phase_ok log p ->
    (forall s, List.In s log -> earlier_loop log s) ->
    phase_ok (append_event log event) p' /\
    forall s, List.In s (append_event log event) -> earlier_loop (append_event log event) s.
  Proof.
    intros Hstep Hok Hold.
    assert (Hinc : forall s, List.In s log -> List.In s (append_event log event)).
    { destruct event; simpl; auto. intros s Hin. apply in_or_app. by left. }
    assert (Hkeep : forall s, List.In s log -> earlier_loop (append_event log event) s).
    { intros s Hin. destruct (Hold _ Hin) as [Hz | (a & Ha & Hb & Horder)]; first by left.
      right. exists a. split; [eapply prefix_extend; eauto | auto]. }
    destruct Hstep as [i s Hi Hl Hend | |a n Hn |a n i s Hi Hloc Hend Horder|a n|p];
      simpl in *.
    - split; first done. intros z Hz. apply in_app_or in Hz as [Hprev | [<- | []]]; auto.
      by left.
    - split; [constructor | auto].
    - split; [|auto]. repeat split; try lia; auto.
    - destruct Hok as (Hp & Hn & Hdone). split.
      + split; [eapply prefix_extend; eauto |]. split; first done.
        intros j Hj. destruct (Z.eq_dec j i) as [-> | Hne].
        * exists s. split; [apply in_or_app; right; by left | auto].
        * destruct (Hdone j ltac:(lia)) as (z & Hz & He & Hl).
          exists z. repeat split; auto.
      + intros z Hz. apply in_app_or in Hz as [Hprev | [<- | []]]; auto.
        right. exists a. split; [eapply prefix_extend; eauto | rewrite Hend; auto with lia].
    - destruct Hok as (Hp & Hn & Hdone). split; [|auto].
      econstructor; [exact Hp | lia | exact Hdone].
    - auto.
  Qed.

  Definition represented log M :=
    forall i m word, 0 <= i < banks -> m.(mloc) = address i ->
      m ∈ M -> m.(mbase).(mval) = VVal word ->
      exists s, List.In s log /\ msg s = m.

  Lemma write_message_source W M s M' m :
    write_step W M (msg s) (store_order modulus s) ∅ (store_after modulus s) M' ->
    m ∈ M' -> m = msg s \/ m ∈ M.
  Proof.
    intros [Hwr _] Hin.
    destruct (decide ((m.(mloc),m.(mto)) = ((msg s).(mloc),(msg s).(mto)))) as [Heq|Hne].
    - left. pose proof (memory_write_new _ _ _ Hwr) as Hnew.
      destruct m as [l t b], (msg s) as [l' t' b']; simpl in *.
      inversion Heq; subst. change (M' !! (l',t') = Some b) in Hin. congruence.
    - right. destruct Hwr as [Hadd _ _ _ _ _].
      change (M !! (m.(mloc),m.(mto)) = Some m.(mbase)).
      rewrite (lookup_mem_addins_old_eq _ _ _ _ _ Hadd Hne). exact Hin.
  Qed.

  Lemma represented_step W M event W' M' log :
    memory_step W M event W' M' -> represented log M ->
    represented (append_event log event) M'.
  Proof.
    intros Hstep Hrep i m word Hi Hloc Hin Hword. destruct Hstep as [s M' _ Hwr | W' M' _ Hframe].
    - destruct (write_message_source _ _ _ _ _ Hwr Hin) as [->|Hold].
      + exists s. split; [apply in_or_app; right; by left | done].
      + destruct (Hrep _ _ _ Hi Hloc Hold Hword) as (z & Hz & He).
        exists z. split; [apply in_or_app; by left | done].
    - apply (Hrep i m word Hi Hloc); last done.
      change (M !! (m.(mloc),m.(mto)) = Some m.(mbase)).
      change (M' !! (m.(mloc),m.(mto)) = Some m.(mbase)) in Hin.
      by rewrite Hloc (Hframe _ _ Hi) in Hin; rewrite Hloc.
  Qed.

  (** Sortedness follows from the actual succession of writer views. The tip
      also remembers the upper bound for older logical tags. *)
  Definition chronological log (p : phase) (W : @threadView loc _) :=
    Sorted (follows modulus) log /\ forall s, List.In s log ->
      ending s <= issued_end p /\ (store_after modulus s).(cur) ⊑ W.(cur).

  Lemma sorted_append log s :
    Sorted (follows modulus) log -> (forall x, List.In x log -> follows modulus x s) ->
    Sorted (follows modulus) (log ++ [s]).
  Proof.
    intros Hsorted Hall. apply Sorted_snoc; first done.
    induction log using rev_ind; constructor.
    apply Hall, in_or_app. right. by left.
  Qed.

  Lemma chronological_step p W M event p' W' M' log :
    loop_step p event p' -> memory_step W M event W' M' -> chronological log p W ->
    chronological (append_event log event) p' W'.
  Proof.
    intros Hp Hm [Hsort Hbound].
    have Hends : issued_end p <= issued_end p' /\
      forall s, event = Some s -> ending s = issued_end p'.
    { destruct Hp; simpl; split; try lia; intros z Hz; inversion Hz; subst; auto. }
    destruct Hends as (Hend & Htag).
    destruct Hm as [s M' Hbefore Hwr | W' M' Hview Hframe]; simpl.
    - have Hgrow : W.(cur) ⊑ (store_after modulus s).(cur).
      { apply cur_mono. by eapply write_step_tview_sqsubseteq. }
      split.
      + apply sorted_append; first done. intros z Hz.
        destruct (Hbound _ Hz) as (Hze & Hzv).
        split; [rewrite (Htag s eq_refl); lia | by rewrite Hbefore].
      + intros z Hz. apply in_app_or in Hz as [Hz | [<- | []]].
        * destruct (Hbound _ Hz). split; [lia | etrans; eauto].
        * split; [rewrite (Htag s eq_refl); lia | reflexivity].
    - split; first done. intros s Hs. destruct (Hbound _ Hs).
      split; [lia | etrans; eauto].
  Qed.

  Record execution_ok (x : snapshot) : Prop := {
    order_ok : chronological (history x) (pc x) (producer x);
    loop_ok : phase_ok (history x) (pc x);
    origins : forall s, List.In s (history x) -> earlier_loop (history x) s;
    source_ok : represented (history x) (mem x)
  }.

  Lemma execution_preserves x y :
    execution_ok x -> execution_step x y -> execution_ok y.
  Proof.
    intros [Hchron Hp Horig Hrep] [e p W M Hloop Hmem].
    destruct (phase_step_ok _ _ _ _ Hloop Hp Horig) as [Hp' Horig'].
    constructor; simpl; eauto using chronological_step, represented_step.
  Qed.

  Theorem reachable_execution x : from_creation x -> execution_ok x.
  Proof.
    intros (W & M & Hfresh & Hrun).
    have Hstart : execution_ok (Snapshot (Clearing 0) W M []).
    { constructor; simpl.
      - split; [constructor | intros s []].
      - done.
      - intros s [].
      - intros i m word Hi Hloc Hin Hword. exfalso.
        change (M !! (mloc m,mto m) = Some (mbase m)) in Hin. rewrite Hloc in Hin.
        exact (Hfresh i _ _ Hi Hin word Hword). }
    clear Hfresh. induction Hrun; eauto using execution_preserves.
  Qed.

  Lemma acquire_source x R tr m R' i word :
    from_creation x -> 0 <= i < banks -> m.(mloc) = address i ->
    read_step R (mem x) tr m AcqRel R' -> m.(mbase).(mval) = VVal word ->
    exists s, List.In s (history x) /\ msg s = m.
  Proof.
    intros Hrun Hi Hloc [_ Hin _] Hword.
    exact (source_ok _ (reachable_execution _ Hrun) i m word Hi Hloc Hin Hword).
  Qed.

  (** At first use the reader has no previous acquired marker. Its poll
      obtains a physical read-from source from the current shared memory. *)
  Theorem execution_initial_poll x R tr m R' word :
    from_creation x -> 0 < stride -> 0 < banks -> 0 < capacity -> 3 * capacity < modulus ->
    m.(mloc) = address (bank_index stride banks 0) ->
    read_step R (mem x) tr m AcqRel R' -> m.(mbase).(mval) = VVal word ->
    exists s, List.In s (history x) /\ msg s = m /\
      forall segment, 0 < segment -> observed_in_window capacity segment (ending s) 0 ->
      (0 < (word - 0 mod modulus) mod modulus <= capacity <-> 0 < ending s).
  Proof.
    intros Hrun Hstride Hbanks Hcap Hmod Hloc Hread Hword.
    destruct (acquire_source x R tr m R' _ word Hrun
      (Z.mod_pos_bound _ banks Hbanks) Hloc Hread Hword) as (s & Hin & Hmsg).
    exists s. split; first done. split; first done. intros seg Hseg Hwindow.
    eapply initial_poll; eauto. by rewrite Hmsg.
  Qed.

  (** Two polls of the same reader, with any number of writer steps between
      them. The second address is computed from the physical word cached by
      the first load. The corresponding capacity history supplies its upper
      bound on how far the writer could have issued. *)
  Theorem execution_repoll earlier now R tr marker R' Rnext trnext sample Rnext'
      prior_bank prior_word word :
    from_creation earlier -> rtc execution_step earlier now ->
    0 < stride -> 0 < banks -> stride * banks <= capacity -> 3 * capacity < modulus ->
    (stride * banks | modulus) ->
    0 <= prior_bank < banks -> marker.(mloc) = address prior_bank ->
    read_step R (mem earlier) tr marker AcqRel R' -> marker.(mbase).(mval) = VVal prior_word ->
    R'.(cur) ⊑ Rnext.(cur) ->
    sample.(mloc) = address (bank_index stride banks prior_word) ->
    read_step Rnext (mem now) trnext sample AcqRel Rnext' -> sample.(mbase).(mval) = VVal word ->
    exists a b, List.In a (history earlier) /\ msg a = marker /\
      List.In b (history now) /\ msg b = sample /\ ending a - 2 * capacity <= ending b /\
      forall segment, 0 < segment -> observed_in_window capacity segment (ending b) (ending a) ->
      (0 < (word - prior_word) mod modulus <= capacity <-> ending a < ending b).
  Proof.
    intros Hearlier Hbetween Hs Hb Hcycle Hmod Hmultiple Hi Hmarker Hacquire Hprior
      Hreader Hsample Hpoll Hword.
    have Hnow : from_creation now.
    { destruct Hearlier as (W & M & Hfresh & Hrun). exists W, M.
      split; first done. by etrans. }
    destruct (acquire_source _ _ _ _ _ _ _ Hearlier Hi Hmarker Hacquire Hprior)
      as (a & Ha & Ea).
    destruct (acquire_source _ _ _ _ _ _ _ Hnow (Z.mod_pos_bound _ banks Hb) Hsample Hpoll Hword)
      as (b & Hbnow & Eb).
    exists a,b. split; first done. split; first done. split; first done. split; first done.
    have Hanow := log_extends _ _ Hbetween _ Ha.
    have Hinvariant := reachable_execution _ Hnow.
    have Hencoded := store_word modulus a. rewrite Ea Hprior in Hencoded.
    injection Hencoded as Eprior.
    rewrite -Ea in Hacquire. rewrite -Eb in Hpoll Hword Hsample.
    have Hlower : ending a - 2 * capacity <= ending b.
    { destruct (origins _ Hinvariant _ Hanow) as [Hz | (start & Hprefix & Hrange & Hrel)].
      - pose proof (store_end_nonnegative modulus b). nia.
      - have Hloc : (msg b).(mloc) = address (bank_index stride banks (ending a)).
        { rewrite Hsample Eprior. f_equal. apply bank_index_wrapped; try assumption; nia. }
        eapply (acquired_sample_lower_bound modulus (history now) (proj1 (order_ok _ Hinvariant))
          stride banks capacity address start a b); eauto. }
    split; first done. intros seg Hseg Hwindow.
    have Eword : word = ending b mod modulus by (pose proof (store_word modulus b); congruence).
    rewrite Eword Eprior. apply available_iff_forward; [nia | done | done |].
    eapply observed_in_window_bound; eauto; nia.
  Qed.


  (** The bank projection and the two endpoint capacity ledger can advance on
      one schedule. Starting a batch issues its end in that same transition.
      The individual bank stores keep the issued end unchanged. *)
  Variable segment : Z.
  Record scheduled := Scheduled { banks_at : snapshot; room_at : window }.
  Inductive scheduled_step (x y : scheduled) : Prop :=
  | Schedule :
      execution_step (banks_at x) (banks_at y) ->
      (room_at x = room_at y \/ window_step capacity segment (room_at x) (room_at y)) ->
      issued_end (pc (banks_at y)) = issued (room_at y) ->
      scheduled_step x y.

  Definition scheduled_from_creation x :=
    exists W M, fresh_banks M /\
      rtc scheduled_step (Scheduled (Snapshot (Clearing 0) W M []) initial_window) x.

  Lemma project_schedule x y :
    rtc scheduled_step x y -> rtc execution_step (banks_at x) (banks_at y).
  Proof.
    induction 1 as [|a b c [Hbank _ _] _ IH]; [constructor | econstructor; eauto].
  Qed.

  Lemma project_creation x : scheduled_from_creation x -> from_creation (banks_at x).
  Proof.
    intros (W & M & Hfresh & Hrun). exists W, M. split; first done.
    exact (project_schedule _ _ Hrun).
  Qed.

  Definition issued_on_schedule x :=
    window_run capacity segment initial_window (room_at x) /\
    forall s, List.In s (history (banks_at x)) ->
      exists at_issue, window_run capacity segment initial_window at_issue /\
        window_run capacity segment at_issue (room_at x) /\ ending s = issued at_issue.

  Lemma scheduled_source x : scheduled_from_creation x -> issued_on_schedule x.
  Proof.
    intros (W & M & _ & Hrun).
    have Hstart : issued_on_schedule (Scheduled (Snapshot (Clearing 0) W M []) initial_window).
    { split; [constructor | by intros s []]. }
    induction Hrun as [|a b c Hstep _ IH]; first done.
    apply IH. destruct Hstart as [Ha Hsources]. destruct Hstep as [Hbank Hroom Hsync].
    assert (Hnext : forall first, window_run capacity segment first (room_at a) ->
      window_run capacity segment first (room_at b)).
    { intros first Hr. destruct Hroom as [<- | Htick]; [done | econstructor; eauto]. }
    split; first by apply Hnext.
    intros s Hin. destruct Hbank as [event p W' M' Hloop Hmem]. simpl in Hin, Hsync.
    destruct event as [new|].
    - apply in_app_or in Hin as [Hold | [<- | []]].
      + destruct (Hsources _ Hold) as (at_issue & Hbegin & Hend & Htag).
        exists at_issue. repeat split; auto.
      + exists (room_at b). split; first by apply Hnext. split; first constructor.
        rewrite -Hsync. inversion Hloop; subst; simpl; assumption.
    - destruct (Hsources _ Hin) as (at_issue & Hbegin & Hend & Htag).
      exists at_issue. repeat split; auto.
  Qed.

  Lemma scheduled_window x s :
    scheduled_from_creation x -> List.In s (history (banks_at x)) ->
    observed_in_window capacity segment (ending s) (consumed (room_at x)).
  Proof.
    intros Hrun Hin. destruct (proj2 (scheduled_source _ Hrun) _ Hin)
      as (w & Hprefix & Hsuffix & Hend).
    exists w, (room_at x). repeat split; auto.
  Qed.

  (** At a poll after draining the cached prefix, the consumed ticket equals
      the absolute end obtained by the earlier successful acquire. This is
      the reader-side alignment supplied by the endpoint. Both physical
      reads and the capacity bound below now come from the same schedule. *)
  Theorem scheduled_repoll earlier now R tr marker R' Rnext trnext sample Rnext'
      prior_bank prior_word word :
    scheduled_from_creation earlier -> rtc scheduled_step earlier now ->
    0 < stride -> 0 < banks -> stride * banks <= capacity -> 3 * capacity < modulus ->
    (stride * banks | modulus) -> 0 < segment ->
    0 <= prior_bank < banks -> marker.(mloc) = address prior_bank ->
    read_step R (mem (banks_at earlier)) tr marker AcqRel R' ->
    marker.(mbase).(mval) = VVal prior_word -> R'.(cur) ⊑ Rnext.(cur) ->
    sample.(mloc) = address (bank_index stride banks prior_word) ->
    read_step Rnext (mem (banks_at now)) trnext sample AcqRel Rnext' ->
    sample.(mbase).(mval) = VVal word ->
    exists a b, List.In a (history (banks_at earlier)) /\ msg a = marker /\
      List.In b (history (banks_at now)) /\ msg b = sample /\
      ending a - 2 * capacity <= ending b /\
      (consumed (room_at now) = ending a -> ending b <= ending a + capacity /\
       (0 < (word - prior_word) mod modulus <= capacity <-> ending a < ending b)).
  Proof.
    intros Hcreated Hrun Hs Hb Hcap Hmod Hmultiple Hseg Hi Hl1 Hr1 Hw1 Hv Hl2 Hr2 Hw2.
    destruct (execution_repoll _ _ _ _ _ _ _ _ _ _ _ _ _ (project_creation _ Hcreated)
      (project_schedule _ _ Hrun) Hs Hb Hcap Hmod Hmultiple Hi Hl1 Hr1 Hw1 Hv Hl2 Hr2 Hw2)
      as (a & b & Ha & Ea & Hbin & Eb & Hfloor & Hguard).
    exists a,b. split; first done. split; first done. split; first done. split; first done.
    split; first done. intros Hdrained.
    have Hwindow : observed_in_window capacity segment (ending b) (ending a).
    { rewrite -Hdrained. apply scheduled_window; last done.
      destruct Hcreated as (W & M & Hfresh & Hprefix). exists W,M. split; first done. by etrans. }
    split; [eapply observed_in_window_bound; eauto; nia | by apply Hguard with segment].
  Qed.

  Corollary scheduled_initial_poll x R tr m R' word :
    scheduled_from_creation x -> 0 < stride -> 0 < banks -> 0 < capacity ->
    3 * capacity < modulus -> 0 < segment -> consumed (room_at x) = 0 ->
    m.(mloc) = address (bank_index stride banks 0) ->
    read_step R (mem (banks_at x)) tr m AcqRel R' -> m.(mbase).(mval) = VVal word ->
    exists s, List.In s (history (banks_at x)) /\ msg s = m /\ 0 <= ending s <= capacity /\
      (0 < (word - 0 mod modulus) mod modulus <= capacity <-> 0 < ending s).
  Proof.
    intros Hcreate Hs Hb Hcap Hmod Hseg Hzero Hloc Hread Hword.
    destruct (execution_initial_poll _ _ _ _ _ _ (project_creation _ Hcreate)
      Hs Hb Hcap Hmod Hloc Hread Hword) as (s & Hin & Hmsg & Hguard).
    exists s. split; first done. split; first done.
    have Hwindow : observed_in_window capacity segment (ending s) 0.
    { rewrite -Hzero. by apply scheduled_window. }
    split; last by apply (Hguard segment Hseg).
    pose proof (observed_in_window_bound _ _ _ _ Hcap Hseg Hwindow).
    pose proof (store_end_nonnegative modulus s). lia.
  Qed.
End BankExecution.
