@moduledoc """
The parts of a system's life that could lose something, as small models that are run in every order. The rules are told in `shiyou/system`; here each is tried, and each is also tried broken, so the model is known to be able to say no.

    homes_of(begin_handover) #=> 1
"""

use("jisho", [:keys])
use("junjo", [:sort_by])
use("retsu", %i[first flat_map is_empty size])

def sorted_by_text(xs)
  sort_by((x) -> to_s(x), xs)
end

def shortest(paths)
  first(sort_by((p) -> size(p), paths))
end

@doc """
begin_handover: the model of a handover from one home to either of two systems. `keep` is what the old home does, `rev` its last number, `to` whom it released to, `has` the number each other side holds a copy at, `open` who serves it, and `sent` every message so far. A message stays in `sent`, so it may come late, twice, or never.

    begin_handover[:keep] #=> :serving
"""
def begin_handover()
  {keep: :serving, rev: 0, to: nil, has: {b: -1, c: -1}, open: [], sent: []}
end

def say(s, m)
  if member?(m, s[:sent])
    s
  else
    assoc(s, :sent, sorted_by_text(append(s[:sent], [m])))
  end
end

def when_true(yes, made)
  if yes
    [made()]
  else
    []
  end
end

def home_moves(s)
  append(
    when_true(
      s[:keep] == :serving and s[:rev] < 1,
      () -> assoc(s, :rev, s[:rev] + 1)
    ),
    when_true(s[:keep] == :serving, () -> assoc(s, :keep, :still)),
    when_true(s[:keep] == :still, () -> assoc(s, :keep, :serving)),
    when_true(s[:keep] != :serving, () -> say(s, [:copy, s[:rev]]))
  )
end

def releases(s, rule)
  flat_map(
    filter((t) -> member?([:held, t, s[:rev]], s[:sent]), %i[b c]),
    fn(t)
      named = if rule == :unnamed
        :any
      else
        t
      end
      when_true(
        s[:keep] == :still,
        fn()
          say(assoc(assoc(s, :keep, :gave), :to, t), [:release, named, s[:rev]])
        end
      )
    end
  )
end

def other_moves(s, rule)
  flat_map(
    %i[b c],
    fn(t)
      has = get(s[:has], t)
      copies = filter((m) -> m[0] == :copy and m[1] > has, s[:sent])
      told = if rule == :eager
        has >= 0
      else
        member?([:release, t, has], s[:sent]) or
          member?([:release, :any, has], s[:sent])
      end
      append(
        map(
          (m) -> say(assoc(s, :has, assoc(s[:has], t, m[1])), [:held, t, m[1]]),
          copies
        ),
        when_true(
          told and not member?(t, s[:open]),
          () -> assoc(s, :open, sorted_by_text(append(s[:open], [t])))
        )
      )
    end
  )
end

@doc """
after_one: every state one event away, under a rule. `:ours` is the design; `:eager` opens on a copy and `:unnamed` releases to nobody by name, and both are here to be caught.

    size(after_one(:ours, begin_handover)) #=> 2
"""
def after_one(rule, s)
  append(home_moves(s), releases(s, rule), other_moves(s, rule))
end

@doc """
every_state: all that can be reached from a start by a step.

    every_state((n) -> filter((m) -> m < 3, [n + 1]), 0) #=> [0, 1, 2]
"""
def every_state(step, start)
  walk_on(step, [start], [start])
end

def walk_on(step, seen, fresh)
  found = filter((s) -> not member?(s, seen), distinct(flat_map(fresh, step)))
  if is_empty(found)
    seen
  else
    walk_on(step, append(seen, found), found)
  end
end

@doc """
homes_of: how many serve the namespace in a state.

    homes_of(begin_handover) #=> 1
"""
def homes_of(s)
  size(s[:open]) + size(filter((k) -> k == :serving, [s[:keep]]))
end

@doc """
hear: one round of news among systems about one offer. `links` says who hears whom, `best` the path each believes, `source` whether the maker still offers it. A system believes the shortest path that it is not itself on; with `careful` false it forgets to look.

    hear({a: [], b: [:a]}, {a: nil, b: nil}, true, true) #=> {a: [:a], b: nil}
"""
def hear(links, best, source, careful)
  reduce(
    fn(acc, me)
      paths = filter(
        (p) -> not p.nil? and not (careful and member?(me, p)),
        map((n) -> get(best, n), get(links, me))
      )
      own = me == :a
      believed = if own and source
        [:a]
      elsif own or is_empty(paths)
        nil
      else
        append([me], shortest(paths))
      end
      assoc(acc, me, believed)
    end,
    {},
    keys(links)
  )
end

def rounds(n, links, best, source, careful)
  reduce((b, _i) -> hear(links, b, source, careful), best, range(0, n))
end

def ring()
  {a: %i[b d], b: %i[a c d], c: %i[b d], d: %i[a b c]}
end

def quiet_ring()
  {a: nil, b: nil, c: nil, d: nil}
end

def handed_over()
  every_state((s) -> after_one(:ours, s), begin_handover)
end

test "in every order of events a namespace never has two homes"
  assert filter((s) -> homes_of(s) > 1, handed_over) == []
end

test "in every order of events the new home has every change"
  assert filter(
    (s) -> not is_empty(s[:open]) and get(s[:has], s[:open][0]) != s[:rev],
    handed_over
  ) == []
end

test "from every state of a handover one home can still be reached"
  stranded = filter(
    fn(s)
      is_empty(
        filter(
          (x) -> homes_of(x) == 1,
          every_state((x) -> after_one(:ours, x), s)
        )
      )
    end,
    filter((s) -> homes_of(s) == 0, handed_over)
  )
  assert stranded == []
end

test "the model catches a side that opens before it is released to"
  states = every_state((s) -> after_one(:eager, s), begin_handover)
  assert not is_empty(filter((s) -> homes_of(s) > 1, states))
end

test "the model catches a release that names nobody"
  states = every_state((s) -> after_one(:unnamed, s), begin_handover)
  assert not is_empty(filter((s) -> homes_of(s) > 1, states))
end

test "an offer reaches a whole ring and leaves it when its maker does"
  full = rounds(4, ring, quiet_ring, true, true)
  assert filter((k) -> get(full, k).nil?, keys(full)) == []
  assert rounds(4, ring, full, false, true) == quiet_ring
end

test "the model catches news that is believed twice"
  full = rounds(4, ring, quiet_ring, true, false)
  assert rounds(12, ring, full, false, false) != quiet_ring
end
