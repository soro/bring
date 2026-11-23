From Coq Require Import List ZArith Lia.
From Bring.SPSC Require Import BankGeometry.
Import ListNotations.
Open Scope nat_scope.

(** FIFO projection at the boundaries of ordinary payload accesses and atomic
    handoffs. [inputs] records values as the producer initializes slots.
    [publications] records the full end on the first release of each batch,
    so a consumer may already read it while other bank stores are pending. *)
Section Fifo.
  Context {A : Type}.
  Variables (capacity segment : nat) (modulus : Z).
  Hypotheses (capacity_pos : 0 < capacity) (segment_pos : 0 < segment)
             (word_margin : (3 * Z.of_nat capacity < modulus)%Z).

  Record fifo_state := Fifo {
    slots : nat -> option A;
    inputs : list A;
    returned : list A;
    publications : list nat;
    cached : nat;
    reclamations : list nat;
    acquired : nat
  }.

  Definition initial := Fifo (fun _ => None) [] [] [0] 0 [0] 0.
  Definition public_end s := hd 0 (publications s).
  Definition enqueues s := firstn (public_end s) (inputs s).

  Definition store (mem : nat -> option A) (ticket : nat) (v : A) :=
    fun index => if Nat.eq_dec index (ticket mod capacity) then Some v else mem index.

  (** A batch copies physical slots, independently of the input history. *)
  Inductive copy_span (mem : nat -> option A) : nat -> list A -> Prop :=
  | copy_zero ticket : copy_span mem ticket []
  | copy_one ticket v rest :
      mem (ticket mod capacity) = Some v ->
      copy_span mem (S ticket) rest -> copy_span mem ticket (v :: rest).

  Definition poll_cache r sample :=
    let distance := ((Z.of_nat sample mod modulus - Z.of_nat r mod modulus) mod modulus)%Z in
    if andb (0 <? distance)%Z (distance <=? Z.of_nat capacity)%Z
    then r + Z.to_nat distance else r.

  (** A poll may sample any end actually published by the writer within
      the lower bound imported from its previous acquire. [floor_from_completed]
      and [poll_copy_spec] in GuardedRead establish this bound under iRC11.
      Erasing the bank address admits additional stale samples. A producer
      refresh similarly chooses an actual, non-regressing reclamation. *)
  Inductive fifo_step : fifo_state -> fifo_state -> Prop :=
  | stage s v :
      length (inputs s) < acquired s + capacity ->
      fifo_step s (Fifo (store (slots s) (length (inputs s)) v)
          (inputs s ++ [v]) (returned s) (publications s)
          (cached s) (reclamations s) (acquired s))
  | publish s :
      public_end s < length (inputs s) ->
      fifo_step s (Fifo (slots s) (inputs s) (returned s)
          (length (inputs s) :: publications s) (cached s) (reclamations s) (acquired s))
  | poll s sample :
      length (returned s) = cached s -> In sample (publications s) ->
      (Z.of_nat (length (returned s)) - 2 * Z.of_nat capacity <= Z.of_nat sample)%Z ->
      fifo_step s (Fifo (slots s) (inputs s) (returned s) (publications s)
          (poll_cache (length (returned s)) sample) (reclamations s) (acquired s))
  | copy s values :
      0 < length values -> length (returned s) + length values <= cached s ->
      length values <= capacity - length (returned s) mod capacity ->
      copy_span (slots s) (length (returned s)) values ->
      fifo_step s (Fifo (slots s) (inputs s) (returned s ++ values)
          (publications s) (cached s) (reclamations s) (acquired s))
  | retire s :
      let r := length (returned s) in let boundary := r - r mod segment in
      hd 0 (reclamations s) < boundary ->
      fifo_step s (Fifo (slots s) (inputs s) (returned s) (publications s)
          (cached s) (boundary :: reclamations s) (acquired s))
  | refresh s seen :
      length (inputs s) = acquired s + capacity ->
      In seen (reclamations s) -> acquired s <= seen ->
      fifo_step s (Fifo (slots s) (inputs s) (returned s) (publications s)
          (cached s) (reclamations s) seen).

  Inductive reachable : fifo_state -> Prop :=
  | start_empty : reachable initial
  | take_step s t : reachable s -> fifo_step s t -> reachable t.

  Lemma distinct_live_slots i j :
    i < j -> j < i + capacity -> i mod capacity <> j mod capacity.
  Proof.
    intros Hlt Hgap Heq.
    pose proof (Nat.div_mod i capacity ltac:(lia)).
    pose proof (Nat.div_mod j capacity ltac:(lia)).
    destruct (Nat.lt_trichotomy (i/capacity) (j/capacity)) as [Hltq|[Heqq|Hgtq]]; nia.
  Qed.

  Lemma span_reads_slots mem r xs :
    copy_span mem r xs -> forall j, j < length xs ->
    nth_error xs j = mem ((r + j) mod capacity).
  Proof.
    induction 1 as [r|r v xs Hslot Htail IH]; intros j Hj; simpl in Hj.
    - lia.
    - destruct j as [|j]; simpl.
      + rewrite Nat.add_0_r. symmetry. exact Hslot.
      + replace (r + S j) with (S r + j) by lia. apply IH. lia.
  Qed.

  Lemma poll_cache_value r sample :
    (Z.of_nat r - 2 * Z.of_nat capacity <= Z.of_nat sample)%Z ->
    sample <= r + capacity -> poll_cache r sample = Nat.max r sample.
  Proof.
    intros Hage Hlead. unfold poll_cache.
    set (d := ((Z.of_nat sample mod modulus - Z.of_nat r mod modulus) mod modulus)%Z).
    destruct (andb (0 <? d)%Z (d <=? Z.of_nat capacity)%Z) eqn:E; unfold d in *.
    - apply Bool.andb_true_iff in E as [Hpos Hmax].
      apply Z.ltb_lt in Hpos. apply Z.leb_le in Hmax.
      assert (Havailable : observed_available modulus (Z.of_nat capacity)
                  (Z.of_nat sample) (Z.of_nat r)) by (split; assumption).
      apply available_iff_forward in Havailable; try lia.
      rewrite forward_distance_exact by lia. rewrite Nat.max_r by lia. lia.
    - rewrite Nat.max_l; [reflexivity|].
      destruct (Nat.le_gt_cases sample r) as [H|H]; [exact H|exfalso].
      assert (Havailable : observed_available modulus (Z.of_nat capacity)
                  (Z.of_nat sample) (Z.of_nat r)).
      { apply available_iff_forward; lia. }
      unfold observed_available in Havailable.
      apply Bool.andb_false_iff in E as [E|E]; [apply Z.ltb_ge in E|apply Z.leb_gt in E]; lia.
  Qed.

  Record fifo_ok s : Prop := {
    input_limit : length (inputs s) <= acquired s + capacity;
    grant_consumed : acquired s <= length (returned s);
    released_consumed : forall n, In n (reclamations s) -> n <= length (returned s);
    read_bounds : length (returned s) <= cached s <= public_end s;
    published_initialized : public_end s <= length (inputs s);
    old_publications : forall n, In n (publications s) -> n <= public_end s;
    copied_values : forall i, i < length (returned s) ->
        nth_error (returned s) i = nth_error (inputs s) i;
    live_slots : forall i, length (returned s) <= i < length (inputs s) ->
        slots s (i mod capacity) = nth_error (inputs s) i
  }.

  Lemma initial_ok : fifo_ok initial.
  Proof.
    constructor; simpl; auto; intros; try lia.
    all: try (destruct H as [<-|[]]; lia).
  Qed.

  Lemma step_ok s t : fifo_ok s -> fifo_step s t -> fifo_ok t.
  Proof.
    intros [W G Re R P Pu O L] Hstep.
    unfold public_end in *.
    destruct Hstep as [s v Hroom|s Hnonempty|s sample Hcached Hin Hage|
      s values Hpos Hwithin Hcontig Hcopy|s r boundary Hnew|s seen Hfull Hin Hlater].
    - constructor; unfold public_end; simpl; rewrite ?app_length; simpl; try assumption; try lia.
      + intros i Hi. rewrite nth_error_app1 by lia. now apply O.
      + intros i [Hlo Hhi]. unfold store.
        destruct (Nat.eq_dec i (length (inputs s))) as [->|Hne].
        * rewrite nth_error_app2 by lia. rewrite Nat.sub_diag.
          destruct (Nat.eq_dec _ _); [reflexivity|contradiction].
        * rewrite nth_error_app1 by lia.
          destruct (Nat.eq_dec _ _) as [Heq|_].
          -- exfalso. apply (distinct_live_slots i (length (inputs s))); lia || assumption.
          -- apply L; lia.
    - constructor; unfold public_end; simpl; try assumption; try lia.
      intros n [<-|Hin]; [lia|specialize (Pu n Hin); lia].
    - pose proof (Pu sample Hin) as Hsample.
      constructor; unfold public_end; simpl; try assumption.
      rewrite poll_cache_value by lia. lia.
    - constructor; unfold public_end; simpl; rewrite ?app_length; try assumption; try lia.
      + intros n Hn. specialize (Re _ Hn). lia.
      + intros i Hi. destruct (Nat.lt_ge_cases i (length (returned s))) as [Hbefore|Hafter].
        * rewrite nth_error_app1 by lia. now apply O.
        * rewrite nth_error_app2 by lia.
          rewrite (span_reads_slots _ _ _ Hcopy) by lia.
          replace (length (returned s) + (i - length (returned s))) with i by lia.
          apply L; lia.
      + intros i Hi. apply L; lia.
    - constructor; unfold public_end; simpl; try assumption; try lia.
      intros n [<-|Hin]; [unfold boundary; lia|now apply Re].
    - constructor; unfold public_end; simpl; try assumption; try lia. now apply Re.
  Qed.

  Lemma reachable_ok s : reachable s -> fifo_ok s.
  Proof. induction 1; [apply initial_ok|eapply step_ok; eauto]. Qed.

  Local Lemma nth_prefix (xs ys : list A) :
    length xs <= length ys ->
    (forall i, i < length xs -> nth_error xs i = nth_error ys i) ->
    xs = firstn (length xs) ys.
  Proof.
    revert ys. induction xs as [|x xs IH]; intros [|y ys] Hlen Hall; simpl in *;
      try reflexivity; try lia.
    pose proof (Hall 0 ltac:(lia)) as Hxy. simpl in Hxy. injection Hxy as ->.
    f_equal. apply IH; [lia|]. intros i Hi. apply (Hall (S i)). lia.
  Qed.

  (** Every successful output is the next value from the published input
      prefix. Staged entries are inaccessible until a release offers them. *)
  Theorem returned_fifo s : reachable s ->
    returned s = firstn (length (returned s)) (enqueues s).
  Proof.
    intro Hrun. destruct (reachable_ok s Hrun) as [W G Re R P Pu O L].
    unfold enqueues. rewrite firstn_firstn, Nat.min_l by lia.
    apply nth_prefix; [lia|assumption].
  Qed.

  Theorem resident_fifo s ticket : reachable s ->
    length (returned s) <= ticket < public_end s ->
    slots s (ticket mod capacity) = nth_error (enqueues s) ticket.
  Proof.
    intros Hrun Hticket. destruct (reachable_ok s Hrun) as [W G Re R P Pu O L].
    rewrite L by lia. unfold enqueues.
    rewrite <- (firstn_skipn (public_end s) (inputs s)) at 1.
    apply nth_error_app1. rewrite firstn_length. lia.
  Qed.
End Fifo.
