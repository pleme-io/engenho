@moduledoc """
network_enforced answers a pod that asks for its network to be enforced: why it may not start here, or nil.

A pod that asks for nothing runs, and a node that holds no network policy says so in an event. One that carries the annotation is refused where nothing enforces it, whatever the node enforces otherwise.

    reason(nil, "why") #=> nil
"""

@doc """
annotation: The pod annotation by which a pod asks to start only where its network is enforced. Its one value is `enforce`, the word of the node's own modes.

    annotation #=> "kakoi.pleme.io/network"
"""
def annotation()
  "kakoi.pleme.io/network"
end

@doc """
reason: Why a pod that states `word` may not start where `open` says what is not held, or nil. A word that is not known is refused, since the pod asked for something.

    reason("enforce", nil) #=> nil
    reason("enforce", "it shares the host's network") #=> "this pod asks for its network to be enforced (kakoi.pleme.io/network), and nothing does so here: it shares the host's network"
    reason("yes", nil) #=> "the annotation kakoi.pleme.io/network takes the value enforce, not yes"
"""
def reason(word, open)
  if word.nil?
    nil
  elsif word != "enforce"
    "the annotation #{annotation} takes the value enforce, not #{word}"
  elsif open != nil
    "this pod asks for its network to be enforced (#{annotation}), and nothing does so here: #{open}"
  end
end
