module ring_slot_safety {
  pure val SLOT_COUNT = 4
  pure val SLOTS = 1.to(SLOT_COUNT)

  var slot_event: int -> int
  var slot_state: int -> int
  var next_event: int
  var published_upto: int
  var emitted: List[int]

  action init = all {
    slot_event' = SLOTS.map(i => (i, 0)).setToMap(),
    slot_state' = SLOTS.map(i => (i, 0)).setToMap(),
    next_event' = 1,
    published_upto' = 0,
    emitted' = [],
  }

  action claim = {
    nondet slot = SLOTS.oneOf()
    all {
      or(slot_state.get(slot) == 0, slot_state.get(slot) == 3),
      slot_event' = slot_event.setBy(slot, _ => next_event),
      slot_state' = slot_state.setBy(slot, _ => 1),
      next_event' = next_event + 1,
      published_upto' = published_upto,
      emitted' = emitted,
    }
  }

  action publish = {
    nondet slot = SLOTS.oneOf()
    all {
      slot_state.get(slot) == 1,
      slot_event.get(slot) == published_upto + 1,
      slot_event' = slot_event,
      slot_state' = slot_state.setBy(slot, _ => 2),
      next_event' = next_event,
      published_upto' = published_upto,
      emitted' = emitted,
    }
  }

  action ack = {
    nondet slot = SLOTS.oneOf()
    all {
      slot_state.get(slot) == 2,
      slot_event.get(slot) == published_upto + 1,
      slot_event' = slot_event,
      slot_state' = slot_state.setBy(slot, _ => 3),
      next_event' = next_event,
      published_upto' = published_upto + 1,
      emitted' = emitted.append(slot_event.get(slot)),
    }
  }

  action step = any { claim, publish, ack }

  val event_counter_unique =
    SLOTS.forall(i => SLOTS.forall(j =>
      or(i == j, slot_state.get(i) == 0, slot_state.get(j) == 0,
         slot_event.get(i) != slot_event.get(j))))

  val live_slot_unpublished =
    SLOTS.forall(i =>
      or(slot_state.get(i) == 0, slot_state.get(i) == 3,
         slot_event.get(i) > published_upto))

  val publish_order_strict =
    emitted.length() <= 1 or
    emitted.slice(1, emitted.length()).indices().forall(i => emitted[i + 1] > emitted[i])

  val watermark_behind_counter = published_upto < next_event
}
