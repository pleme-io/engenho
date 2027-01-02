@moduledoc """
bus decides what one system says to its neighbours and which words of theirs it keeps.

What this system holds and what came by the road go in as JSON text; what is said, kept and listened to comes out as data, and Rust does it. The word itself is made, signed and judged by engenho: here it is only carried.

    road_to("a", "b") #=> "engenho.hello.b.a"
"""

@doc """
field: A record's value at a key, or the default when it is absent or the record is not one.

    field({"a" => 1}, "a", 0) #=> 1
    field(nil, "a", 0) #=> 0
"""
def field(m, key, default)
  if not map?(m)
    default
  elsif get(m, key).nil?
    default
  else
    get(m, key)
  end
end

@doc """
road_to: Where the word of one system for another is said. Whoever it is for listens to all that are for it.

    road_to("x", "y") #=> "engenho.hello.y.x"
"""
def road_to(from, to)
  "engenho.hello.#{to}.#{from}"
end

def status_of(neighbour)
  field(neighbour, "status", {})
end

@doc """
words: What this system says, one word for each neighbour that it can speak to.

    words({"neighbours" => [{"status" => {}}]}) #=> []
"""
def words(facts)
  filter(
    (word) -> word != nil,
    map(
      (neighbour) -> field(status_of(neighbour), "hello", nil),
      field(facts, "neighbours", [])
    )
  )
end

@doc """
ours: The id of this system, as its own words say it, or nil while it says none.

    ours({}) #=> nil
"""
def ours(facts)
  said = words(facts)
  if length(said) == 0
    nil
  else
    field(said[0], "from", nil)
  end
end

@doc """
known: The ids of the neighbours that this system named.

    known({"neighbours" => [{"status" => {"id" => "b"}}]}) #=> ["b"]
"""
def known(facts)
  filter(
    (id) -> id != nil,
    map(
      (neighbour) -> field(status_of(neighbour), "id", nil),
      field(facts, "neighbours", [])
    )
  )
end

@doc """
kept?: Whether a word that came is handed on: it is for this system, and from a neighbour it named. Whether it is true is for engenho to say, by its signature.

    kept?({}, {"from" => "b", "to" => "a"}) #=> false
"""
def kept?(facts, word)
  ours(facts) != nil and
    field(word, "to", nil) == ours(facts) and
    member?(field(word, "from", nil), known(facts))
end

def say(word)
  {
    "at" => road_to(field(word, "from", ""), field(word, "to", "")),
    "word" => word
  }
end

@doc """
next: What is listened to, said and kept.

    next({})["listens"] #=> nil
"""
def next(facts)
  {
    "listens" => if ours(facts).nil?
      nil
    else
      road_to("*", ours(facts))
    end,
    "says" => map(say, words(facts)),
    "keeps" => filter((word) -> kept?(facts, word), field(facts, "heard", []))
  }
end

@doc """
decide: The same as `next`, from text to text.

    json_read(decide("{}")).says #=> []
"""
def decide(text)
  json_stringify(next(json_read(text)))
end

def two()
  {
    "neighbours" => [
      {"status" => {"id" => "b", "hello" => {"from" => "a", "to" => "b"}}},
      {"status" => {"id" => "c"}}
    ]
  }
end

test "a system says its word to each neighbour and listens for its own"
  found = next(two)
  assert found["says"] ==
    [{"at" => "engenho.hello.b.a", "word" => {"from" => "a", "to" => "b"}}]
  assert found["listens"] == "engenho.hello.a.*"
end

test "a word from a system that nobody here named, or for another, is not kept"
  good = {"from" => "c", "to" => "a"}
  bad = [{"from" => "d", "to" => "a"}, {"from" => "b", "to" => "c"}, nil, "x"]
  assert filter((word) -> kept?(two, word), append([good], bad)) == [good]
end
