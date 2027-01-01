@moduledoc """
The parts of a system's life that could lose something, as small models that are run in every order. The rules are told in `shiyou/system`; here each is tried, and each is also tried broken, so the model is known to be able to say no.

    homes_of(begin_handover) #=> 1
"""

use("jisho", [:merge])
use("junjo", [:sort_by])
use("retsu", %i[flat_map is_empty size])
use("shiyou/system", [:tie])

@doc """
sorted_by_text: A list in the order of its texts, so two states with the same parts are one state.

    sorted_by_text([:b, :a]) #=> [:a, :b]
"""
def sorted_by_text(xs)
  sort_by((x) -> to_s(x), xs)
end

@doc """
begin_handover: the model of a handover from one home to either of two systems. `keep` is what the old home does, `rev` its last number, `to` whom it released to, `has` the number each other side holds a copy at, `open` who serves it, and `sent` every message so far. A message stays in `sent`, so it may come late, twice, or never.

    begin_handover[:keep] #=> :serving
"""
def begin_handover()
  {keep: :serving, rev: 0, to: nil, has: {b: -1, c: -1}, open: [], sent: []}
end

@doc """
say: The state with a message sent, once.

    say({sent: []}, :m) #=> {sent: [:m]}
"""
def say(s, m)
  if member?(m, s[:sent])
    s
  else
    assoc(s, :sent, sorted_by_text(append(s[:sent], [m])))
  end
end

@doc """
when_true: One move when it is allowed, none when it is not.

    when_true(false, () -> 1) #=> []
"""
def when_true(yes, made)
  if yes
    [made()]
  else
    []
  end
end

@doc """
home_moves: What the home of an object can do next in a handover.
"""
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

@doc """
releases: The ways the home can give an object up. The rule `:hasty` forgets the last copy, and `:unnamed` names nobody.
"""
def releases(s, rule)
  at = if rule == :hasty
    0
  else
    s[:rev]
  end
  flat_map(
    filter((t) -> member?([:held, t, at], s[:sent]), %i[b c]),
    fn(t)
      named = if rule == :unnamed
        :any
      else
        t
      end
      when_true(
        s[:keep] == :still,
        () -> say(assoc(assoc(s, :keep, :gave), :to, t), [:release, named, at])
      )
    end
  )
end

@doc """
other_moves: What the two that wait can do next. The rule `:eager` opens without being told to.
"""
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
after_one: every state one event away, under a rule. `:ours` is the design; `:eager` opens on a copy, `:unnamed` releases to nobody by name and `:hasty` releases to a copy that is behind, and all three are here to be caught.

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

@doc """
walk_on: Every state that can be reached from the fresh ones, added to the seen.

    walk_on((x) -> [x], [1], [1]) #=> [1]
"""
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
handed_over: Every state a handover can reach when the home follows our rule.
"""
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

test "the model catches a handover that lets go to a copy that is behind"
  states = every_state((s) -> after_one(:hasty, s), begin_handover)
  assert not is_empty(
    filter(
      fn(s)
        not is_empty(
          filter(
            (t) -> member?(t, s[:open]) and get(s[:has], t) < s[:rev],
            %i[b c]
          )
        )
      end,
      states
    )
  )
end

@doc """
begin_hold: the model of any hold. `given` is the newest number, `knows` the number each of two would-be holders was told, `seen` the newest number the thing itself has kept, `newest` the newest it ever let through, and `back` whether it once let an older one through.

    begin_hold[:given] #=> 1
"""
def begin_hold()
  {given: 1, knows: {a: 1, b: 0}, seen: 0, newest: 0, back: false}
end

@doc """
hold_moves: every event of a hold: it is given to the other, the news of that arrives or does not, the thing starts again, and either acts whenever it likes, however late. `:ours` keeps the number on disk; `:blind` does not look at it and `:forgetful` loses it at a restart, and both are here to be caught.

    size(hold_moves(:ours, begin_hold)) #=> 2
"""
def hold_moves(rule, s)
  taker = if s[:given] % 2 == 0
    :b
  else
    :a
  end
  append(
    when_true(s[:given] < 4, () -> assoc(s, :given, s[:given] + 1)),
    when_true(
      get(s[:knows], taker) != s[:given],
      () -> assoc(s, :knows, assoc(s[:knows], taker, s[:given]))
    ),
    when_true(rule == :forgetful and s[:seen] > 0, () -> assoc(s, :seen, 0)),
    flat_map(
      %i[a b],
      fn(who)
        n = get(s[:knows], who)
        when_true(
          n > 0 and (n >= s[:seen] or rule == :blind),
          fn()
            assoc(
              assoc(assoc(s, :seen, n), :newest, max_of(n, s[:newest])),
              :back,
              s[:back] or n < s[:newest]
            )
          end
        )
      end
    )
  )
end

@doc """
max_of: The larger of two.

    max_of(1, 2) #=> 2
"""
def max_of(a, b)
  if a > b
    a
  else
    b
  end
end

@doc """
slips: The states in which a hold went backward under a rule.
"""
def slips(rule)
  filter((s) -> s[:back], every_state((s) -> hold_moves(rule, s), begin_hold))
end

test "in every order of events nothing is done under an older number"
  assert slips(:ours) == []
end

test "the model catches a thing that does not look at the number or forgets it"
  assert not is_empty(slips(:blind))
  assert not is_empty(slips(:forgetful))
end

@doc """
begin_homes: the model of a home that goes away, comes back, and is restored from an old copy. `at` is what each system does, `knows` the highest number of this home each has met, `sent` the releases told, which are told for ever.

    begin_homes[:at][:a] #=> :serving
"""
def begin_homes()
  {at: {a: :serving, b: :none}, knows: {a: 1, b: 0}, sent: []}
end

@doc """
put_home: The state with one side at a place and knowing a number.
"""
def put_home(s, who, at, number)
  assoc(
    assoc(s, :at, assoc(s[:at], who, at)),
    :knows,
    assoc(s[:knows], who, number)
  )
end

@doc """
home_events: every event of that model. `:ours` is the design; `:unnumbered` takes a release that was already used, `:proud` serves from an old copy without asking, and `:same` asks but keeps the number it had, and all three are here to be caught.

    size(home_events(:ours, begin_homes)) #=> 2
"""
def home_events(rule, s)
  flat_map(
    [%i[a b], %i[b a]],
    fn(p)
      me = p[0]
      other = p[1]
      at = get(s[:at], me)
      n = get(s[:knows], me)
      theirs = get(s[:knows], other)
      append(
        when_true(
          at == :serving and n < 4,
          () -> say(put_home(s, me, :none, n + 1), [other, n + 1])
        ),
        map(
          (m) -> put_home(s, me, :serving, m[1]),
          filter(
            fn(m)
              m[0] == me and at == :none and (m[1] > n or rule == :unnumbered)
            end,
            s[:sent]
          )
        ),
        when_true(
          me == :a and n > 0 and n < 4,
          () -> put_home(s, me, :back, 1)
        ),
        when_true(
          at == :back and rule == :proud,
          () -> put_home(s, me, :serving, n)
        ),
        when_true(at == :back and theirs > n, () -> put_home(s, me, :none, n)),
        when_true(
          at == :back and theirs <= n and rule != :proud,
          fn()
            above = if rule == :same
              n
            else
              n + 1
            end
            put_home(put_home(s, other, :none, above), me, :serving, above)
          end
        )
      )
    end
  )
end

@doc """
two_homes: The states in which both sides serve at once under a rule.
"""
def two_homes(rule)
  filter(
    (s) -> s[:at][:a] == :serving and s[:at][:b] == :serving,
    every_state((s) -> home_events(rule, s), begin_homes)
  )
end

test "a home that went away and came back, or came back from a copy, is never two"
  assert two_homes(:ours) == []
end

test "the model catches a used release, a proud copy and a number that did not rise"
  assert not is_empty(two_homes(:unnumbered))
  assert not is_empty(two_homes(:proud))
  assert not is_empty(two_homes(:same))
end

@doc """
begin_outage: the model of an engenho and its system that stop hearing each other. `most` is whether the system still hears most seats, `kept` whether the engenho still has its store.

    begin_outage[:kept] #=> true
"""
def begin_outage()
  {up: true, most: true, mine: :open, theirs: :open, kept: true}
end

@doc """
outage_moves: every event of an outage. In `:ours` only the system closes the tie, and only with most seats; with `:either` the engenho closes it too, for silence alone, and with `:alone` a system without most seats closes it.

    size(outage_moves(:ours, begin_outage)) #=> 2
"""
def outage_moves(rule, s)
  append(
    [assoc(s, :up, not s[:up]), assoc(s, :most, not s[:most])],
    when_true(not s[:up] and s[:mine] == :open, () -> assoc(s, :mine, :quiet)),
    when_true(
      s[:up] and s[:mine] == :quiet and s[:theirs] == :open,
      () -> assoc(s, :mine, :open)
    ),
    when_true(
      not s[:up] and s[:theirs] == :open and (s[:most] or rule == :alone),
      () -> assoc(assoc(s, :theirs, :apart), :unsafe, not s[:most])
    ),
    when_true(
      s[:up] and s[:theirs] == :apart and s[:kept],
      () -> assoc(assoc(s, :mine, :apart), :kept, false)
    ),
    when_true(
      rule == :either and s[:mine] == :quiet,
      () -> assoc(assoc(s, :mine, :apart), :kept, false)
    )
  )
end

@doc """
lost_stores: The states in which an outage lost a write or opened a store that was not safe.
"""
def lost_stores(rule)
  filter(
    (s) -> not s[:kept] and s[:theirs] == :open or s[:unsafe] == true,
    every_state((s) -> outage_moves(rule, s), begin_outage)
  )
end

test "an outage empties no store that its system still counts on"
  assert lost_stores(:ours) == []
end

test "the model catches an engenho that empties itself for silence and a system that acts without most seats"
  assert not is_empty(lost_stores(:either))
  assert not is_empty(lost_stores(:alone))
end

@doc """
begin_tie: the model of one side of a tie, watching another that may leave without a word. `at` is this side's state, `there` whether the other still is, `told` the number of its last mark, and `heard` the last one believed.

    begin_tie[:at] #=> :apart
"""
def begin_tie()
  {at: :apart, there: true, told: 0, heard: 0}
end

@doc """
tie_moves: every event of a tie. An old mark may be heard again at any time; with `counts` false it is believed again.

    size(tie_moves(true, begin_tie)) #=> 2
"""
def tie_moves(counts, s)
  fresh = s[:told] > 0 and (s[:told] > s[:heard] or not counts)
  now = filter((t) -> t[:name] == s[:at], tie)[0]
  up = filter((x) -> member?(x, %i[proving open]), append([s[:at]], now[:next]))
  down = filter((x) -> member?(x, %i[quiet closing apart]), now[:next])
  append(
    when_true(s[:there] and s[:told] < 4, () -> assoc(s, :told, s[:told] + 1)),
    when_true(s[:there], () -> assoc(s, :there, false)),
    flat_map(
      up,
      (x) -> when_true(fresh, () -> assoc(assoc(s, :heard, s[:told]), :at, x))
    ),
    map((x) -> assoc(s, :at, x), down)
  )
end

@doc """
ghosts: The states in which a side that is gone could still be heard as if it were there.
"""
def ghosts(counts)
  left = filter(
    (s) -> not s[:there] and s[:at] == :apart and s[:heard] == s[:told],
    every_state((s) -> tie_moves(counts, s), begin_tie)
  )
  filter(
    fn(s)
      not is_empty(
        filter(
          (x) -> x[:at] == :open,
          every_state((x) -> tie_moves(counts, x), s)
        )
      )
    end,
    left
  )
end

test "from every state of a tie it can come to rest apart"
  states = every_state((s) -> tie_moves(true, s), begin_tie)
  assert filter(
    fn(s)
      is_empty(
        filter(
          (x) -> x[:at] == :apart,
          every_state((x) -> tie_moves(true, x), s)
        )
      )
    end,
    states
  ) == []
end

test "one that left is never open again on an old word"
  assert ghosts(true) == []
end

test "the model catches an old word that is believed twice"
  assert not is_empty(ghosts(false))
end

@doc """
begin_proof: the model of how a tie wears. `asked` is the age of the question that is out, `proven` that of the question the last proof answered, `gone` how long the other has been away, and `mail` whether an answer is under way. Five stands for any age above.

    begin_proof[:proven] #=> 5
"""
def begin_proof()
  {asked: 5, proven: 5, gone: 0, mail: false, open: false}
end

@doc """
older: an age one step on; five stays five.

    older(5) #=> 5
"""
def older(age)
  if age >= 5
    5
  else
    age + 1
  end
end

@doc """
proof_moves: every event between one side and the other it watches. A proof is good for two steps. In `:ours` its age is that of the question it answers; with `:arrival` it counts from when the answer came, with `:latched` an open tie stays open until somebody says otherwise, and with `:replayed` an old answer counts again.

    size(proof_moves(:ours, begin_proof)) #=> 3
"""
def proof_moves(rule, s)
  told = fn(x)
    fresh = x[:proven] < 2
    assoc(x, :open, fresh or rule == :latched and x[:open])
  end
  away = if s[:gone] == 0
    0
  else
    older(s[:gone])
  end
  later = assoc(
    assoc(assoc(s, :asked, older(s[:asked])), :proven, older(s[:proven])),
    :gone,
    away
  )
  worth = if rule == :arrival
    0
  else
    s[:asked]
  end
  map(
    told,
    append(
      [later, assoc(assoc(s, :asked, 0), :mail, false)],
      when_true(s[:gone] == 0, () -> assoc(s, :gone, 1)),
      when_true(
        s[:gone] == 0 and s[:asked] < 5 and not s[:mail],
        () -> assoc(s, :mail, true)
      ),
      when_true(s[:mail], () -> assoc(assoc(s, :mail, false), :proven, worth)),
      when_true(
        rule == :replayed and s[:proven] < 5,
        () -> assoc(s, :proven, 0)
      )
    )
  )
end

@doc """
outlived: the states in which a tie is open to one that has been away longer than a proof is good for.

    outlived(:ours) #=> []
"""
def outlived(rule)
  filter(
    (s) -> s[:open] and s[:gone] > 3,
    every_state((s) -> proof_moves(rule, s), begin_proof)
  )
end

test "a tie never outlives its last proof, and nobody has to notice"
  assert outlived(:ours) == []
end

test "the model catches a tie that stays by itself, a proof dated by its arrival and an old answer that counts again"
  assert filter(
    (rule) -> is_empty(outlived(rule)),
    %i[latched arrival replayed]
  ) == []
end

@doc """
led_to: where a name leads from one system in a wide web of systems. Each has ten below it by number, one above and one beside. It is worked out from that system's own place, because no list of them all exists. It is nil when the name is not known there.

    led_to(12, :up) #=> 1
"""
def led_to(place, name)
  if name == :up and place > 0
    floor((place - 1) / 10)
  elsif name == :up
    nil
  elsif name == :beside
    place + 1
  else
    place * 10 + 1 + name
  end
end

@doc """
walk_to: where a list of names leads, each read by the system the last one led to. `gone` are systems that do not answer.

    walk_to([1, 0], 0, []) #=> 21
"""
def walk_to(names, start, gone)
  reduce(
    fn(at, n)
      if at.nil? or member?(at, gone)
        nil
      else
        led_to(at, n)
      end
    end,
    start,
    names
  )
end

@doc """
find: the id that was asked for, when one of several walks ends at it, and nil when none does.

    find([[1], [2]], 0, 3, []) #=> 3
"""
def find(walks, start, id, gone)
  if member?(id, map((w) -> walk_to(w, start, gone), walks))
    id
  end
end

test "twelve names reach one system in a million million"
  assert walk_to(map((_i) -> 0, range(0, 12)), 0, []) == 111_111_111_111
end

test "a walk round and round still ends"
  assert walk_to(flat_map(range(0, 50), (_i) -> [3, :up]), 0, []) == 0
end

test "a name that leads elsewhere now is refused and not followed"
  assert find([[1]], 0, 99, []).nil?
end

test "with one system gone another walk still ends at the id"
  assert find([[1, 0]], 0, 21, [2]).nil?
  assert find([[1, 0], [0, 9, :beside]], 0, 21, [2]) == 21
end

@doc """
begin_gap: the model of an airgap. `open` is the road, `moved` whether the rules changed since they were last seen right, `quiet` how many beats passed since a good try, and `early` whether something started before the road was ever tried shut.

    begin_gap[:open] #=> true
"""
def begin_gap()
  {
    open: true,
    moved: false,
    tried: false,
    ran: false,
    early: false,
    watch: true,
    quiet: 0,
    told: false,
    counts: false
  }
end

@doc """
gap_moves: every event around one airgap. In `:ours` nothing starts before a good try, a try also reads the number of the rules, silence is told, and an airgap that was told stays told. `:hurried` starts first, `:only_tries` does not read the number, `:trusting` takes silence for closed, and `:forgiving` forgets when the road shuts again.

    size(gap_moves(:ours, begin_gap)) #=> 2
"""
def gap_moves(rule, s)
  good = not s[:open] and (rule == :only_tries or not s[:moved])
  fresh = rule == :trusting or s[:watch] and s[:quiet] < 2
  silent = s[:quiet] >= 1 and rule != :trusting
  if s[:counts]
    []
  else
    append(
      when_true(s[:open] and not s[:ran], () -> assoc(s, :open, false)),
      when_true(
        not s[:ran] and (s[:tried] and good or rule == :hurried),
        () -> merge(s, {ran: true, early: not s[:tried]})
      ),
      when_true(
        s[:ran] and not s[:open],
        () -> merge(s, {open: true, moved: true})
      ),
      when_true(
        s[:ran] and s[:open],
        fn()
          if rule == :forgiving
            merge(s, {open: false, moved: false, told: false})
          else
            assoc(s, :open, false)
          end
        end
      ),
      when_true(
        s[:watch],
        fn()
          if good
            merge(s, {tried: true, quiet: 0})
          else
            assoc(s, :told, s[:told] or s[:ran])
          end
        end
      ),
      when_true(s[:watch] and s[:ran], () -> assoc(s, :watch, false)),
      when_true(
        s[:ran] and not s[:watch] and s[:quiet] < 2,
        () -> merge(s, {quiet: s[:quiet] + 1, told: s[:told] or silent})
      ),
      when_true(
        s[:ran] and
          not s[:told] and
          fresh and
          (good or rule == :trusting and not s[:watch]),
        () -> assoc(s, :counts, true)
      )
    )
  end
end

@doc """
leaks: the states where something started before the road was shut, a result counts though the road was opened, or silence was told to nobody.

    leaks(:ours) #=> []
"""
def leaks(rule)
  filter(
    fn(s)
      s[:early] or
        s[:counts] and s[:moved] or
        not s[:watch] and s[:quiet] >= 2 and not s[:told]
    end,
    every_state((s) -> gap_moves(rule, s), begin_gap)
  )
end

test "in every order of events nothing counts from behind a road that was opened"
  assert leaks(:ours) == []
end

test "an airgap that held can still count and one that opened can still be told"
  seen = every_state((s) -> gap_moves(:ours, s), begin_gap)
  assert not is_empty(filter((s) -> s[:counts], seen))
  assert not is_empty(filter((s) -> s[:told] and s[:moved], seen))
end

test "the model catches a start before the try, a number that is not read, silence that is believed and a disturbance that is forgiven"
  assert filter(
    (rule) -> is_empty(leaks(rule)),
    %i[hurried only_tries trusting forgiving]
  ) == []
end

@doc """
begin_raised: the model of how an environment ends. `thing` is what was made, `rule` the end that something else keeps, and `maker` whether its maker is still there.

    begin_raised[:maker] #=> true
"""
def begin_raised()
  {maker: true, thing: false, rule: false, going: false}
end

@doc """
raise_moves: every event in the life of what an environment made; the maker may be gone for good at any point. In `:ours` the end is written before the thing is made and taken away after it. `:late` makes the thing first, `:tidy` takes the end away first, and `:alone` writes no end at all.

    size(raise_moves(:ours, begin_raised)) #=> 3
"""
def raise_moves(rule, s)
  append(
    when_true(
      s[:maker] and not s[:going] and not s[:rule] and rule != :alone,
      () -> assoc(s, :rule, true)
    ),
    when_true(
      s[:maker] and
        not s[:going] and
        not s[:thing] and
        (s[:rule] or rule != :ours and rule != :tidy),
      () -> assoc(s, :thing, true)
    ),
    when_true(s[:maker] and not s[:going], () -> assoc(s, :going, true)),
    when_true(
      s[:maker] and s[:going] and s[:thing] and (rule != :tidy or not s[:rule]),
      () -> assoc(s, :thing, false)
    ),
    when_true(
      s[:maker] and s[:going] and s[:rule] and (rule == :tidy or not s[:thing]),
      () -> assoc(s, :rule, false)
    ),
    when_true(s[:maker], () -> assoc(s, :maker, false)),
    when_true(s[:rule], () -> merge(s, {thing: false, rule: false}))
  )
end

@doc """
stranded: the states where something is left, its maker is gone, and nothing will ever end it.

    stranded(:ours) #=> []
"""
def stranded(rule)
  filter(
    (s) -> s[:thing] and not s[:maker] and not s[:rule],
    every_state((s) -> raise_moves(rule, s), begin_raised)
  )
end

test "wherever its maker is lost what was made still ends"
  assert stranded(:ours) == []
end

test "the model catches an end that is written late, taken away early or left to the maker"
  assert filter((rule) -> is_empty(stranded(rule)), %i[late tidy alone]) == []
end

@doc """
begin_split: the model of a system `a` that gives two of its engenhos, `x` and `y`, to a new system `b`, and may get them back. `seats` is who each system counts on, `holds` whose history each engenho has, `took` the last number each system took it under, and `sent` every word so far, which may come late or twice.

    begin_split[:seats][:b] #=> [:second]
"""
def begin_split()
  {
    seats: {a: %i[first x y], b: [:second]},
    holds: {x: :a, y: :a},
    took: {a: {x: 0, y: 0}, b: {x: 0, y: 0}},
    sent: [],
    mixed: false
  }
end

def without_seat(s, who, one)
  left = filter((x) -> x != one, get(s[:seats], who))
  assoc(s, :seats, assoc(s[:seats], who, left))
end

def let_go(rule, s, who, one)
  other = if who == :a
    :b
  else
    :a
  end
  number = get(get(s[:took], who), one) + 1
  seats = get(s[:seats], who)
  when_true(
    member?(one, seats) and number < 3 and (size(seats) > 1 or rule == :all_go),
    () -> say(without_seat(s, who, one), [:release, one, other, number])
  )
end

def emptied(rule, s, one)
  holds = get(s[:holds], one)
  released = filter((m) -> m[0] == :release and m[1] == one, s[:sent])
  seated = holds != nil and member?(one, get(s[:seats], holds))
  flat_map(
    filter((m) -> m[2] != holds, released),
    fn(m)
      when_true(
        holds != nil and (not seated or rule == :hasty),
        fn()
          say(
            assoc(s, :holds, assoc(s[:holds], one, nil)),
            [:empty, one, m[2], m[3]]
          )
        end
      )
    end
  )
end

def let_in(rule, s, who, one)
  flat_map(
    filter((m) -> m[0] == :release and m[1] == one and m[2] == who, s[:sent]),
    fn(m)
      empty = member?([:empty, one, who, m[3]], s[:sent])
      newer = m[3] > get(get(s[:took], who), one)
      taken = assoc(
        s[:took],
        who,
        assoc(
          get(s[:took], who),
          one,
          max_of(m[3], get(get(s[:took], who), one))
        )
      )
      when_true(
        (empty or rule == :brings) and (newer or rule == :used),
        fn()
          merge(
            s,
            {
              took: taken,
              holds: assoc(s[:holds], one, who),
              mixed: s[:mixed] or not empty,
              seats: assoc(
                s[:seats],
                who,
                sorted_by_text(distinct(append(get(s[:seats], who), [one])))
              )
            }
          )
        end
      )
    end
  )
end

@doc """
split_moves: every event of a split, under a rule. `:ours` is the design. With `:hasty` an engenho empties itself before it is let go, with `:brings` it is let in with the history it has, with `:used` an old release counts again, and with `:all_go` the last seat may leave.

    size(split_moves(:ours, begin_split)) #=> 2
"""
def split_moves(rule, s)
  flat_map(
    %i[x y],
    fn(one)
      append(
        flat_map(%i[a b], (who) -> let_go(rule, s, who, one)),
        emptied(rule, s, one),
        flat_map(%i[a b], (who) -> let_in(rule, s, who, one))
      )
    end
  )
end

@doc """
cut: the states of a split where a system counts on an engenho that does not hold its history, has no seat left, or got the history of the other.

    cut(:ours) #=> []
"""
def cut(rule)
  start = if rule == :all_go
    assoc(begin_split, :seats, {a: %i[x y], b: [:second]})
  else
    begin_split
  end
  filter(
    fn(s)
      empty_seat = fn(who)
        any_of(
          fn(one)
            member?(one, get(s[:seats], who)) and get(s[:holds], one) != who
          end,
          %i[x y]
        )
      end
      s[:mixed] or
        empty_seat(:a) or
        empty_seat(:b) or
        is_empty(s[:seats][:a]) or
        is_empty(s[:seats][:b])
    end,
    every_state((s) -> split_moves(rule, s), start)
  )
end

def any_of(f, xs)
  not is_empty(filter(f, xs))
end

test "in every order of events a split leaves each engenho one system, and each system its seats"
  assert cut(:ours) == []
  ends = every_state((s) -> split_moves(:ours, s), begin_split)
  assert any_of((s) -> s[:seats][:b] == %i[second x y], ends)
  assert any_of(
    (s) -> s[:seats][:a] == %i[first x y] and s[:took][:a][:x] == 2,
    ends
  )
end

test "the model catches an engenho that empties too early, brings what it had, comes on an old release or leaves nobody"
  assert filter((rule) -> is_empty(cut(rule)), %i[hasty brings used all_go]) ==
    []
end
