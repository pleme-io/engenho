@moduledoc """
bus decides what one system says to its neighbours and which words of theirs it keeps.

What this system holds and what came by the road go in as JSON text; what is said, kept and listened to comes out as data, and Rust does it. The word itself is made, signed and judged by engenho: here it is only carried.

    road_to("a", "b") #=> "engenho.word.b.a"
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

    road_to("x", "y") #=> "engenho.word.y.x"
"""
def road_to(from, to)
  "engenho.word.#{to}.#{from}"
end

def status_of(neighbour)
  field(neighbour, "status", {})
end

@doc """
said_to: What engenho says to one neighbour: who it is, and what it offers, each as the kind that holds it on the other side.

    said_to({"status" => {"hello" => {"from" => "a"}}}) #=> [{"kind" => "Hello", "spec" => {"from" => "a"}}]
    said_to({}) #=> []
"""
def said_to(neighbour)
  status = status_of(neighbour)
  said = [
    ["Hello", field(status, "hello", nil)],
    ["News", field(field(status, "news", {}), "says", nil)]
  ]
  map(
    (one) -> {"kind" => one[0], "spec" => one[1]},
    filter((one) -> one[1] != nil, said)
  )
end

@doc """
words: All that this system says.

    words({"neighbours" => [{"status" => {}}]}) #=> []
"""
def words(facts)
  flatten(map(said_to, field(facts, "neighbours", [])))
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
    field(field(said[0], "spec", {}), "from", nil)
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

    kept?({}, {"kind" => "Hello", "spec" => {"from" => "b", "to" => "a"}}) #=> false
"""
def kept?(facts, word)
  spec = field(word, "spec", {})
  ours(facts) != nil and
    member?(field(word, "kind", ""), %w[Hello News]) and
    field(spec, "to", nil) == ours(facts) and
    member?(field(spec, "from", nil), known(facts))
end

def say(word)
  spec = field(word, "spec", {})
  {
    "at" => road_to(field(spec, "from", ""), field(spec, "to", "")),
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
      {
        "status" => {
          "id" => "b",
          "hello" => {"from" => "a", "to" => "b"},
          "news" => {"says" => {"from" => "a", "to" => "b"}, "heard" => 3}
        }
      },
      {"status" => {"id" => "c"}}
    ]
  }
end

def as(kind, from, to)
  {"kind" => kind, "spec" => {"from" => from, "to" => to}}
end

test "a system says who it is and what it offers, and listens for its own"
  found = next(two)
  assert map((one) -> one["word"], found["says"]) ==
    [as("Hello", "a", "b"), as("News", "a", "b")]
  assert distinct(map((one) -> one["at"], found["says"])) ==
    ["engenho.word.b.a"]
  assert found["listens"] == "engenho.word.a.*"
end

test "a word from a system that nobody here named, for another, or of another kind, is not kept"
  good = as("News", "c", "a")
  bad = [
    as("Hello", "d", "a"),
    as("Hello", "b", "c"),
    as("Secret", "b", "a"),
    nil,
    "x"
  ]
  assert filter((word) -> kept?(two, word), append([good], bad)) == [good]
end
