@moduledoc """
closed answers a pod that asks to be cut off from the network: why it may not start here, or nil.

A pod that asks for nothing runs, and a node that holds no network policy says so in an event. One that carries the annotation is refused where its network cannot be held shut, whatever the node enforces otherwise.

    reason(nil, "why") #=> nil
"""

@doc """
annotation: The pod annotation by which a pod asks to start only where its network is held shut. Its one value is `required`.

    annotation #=> "kakoi.pleme.io/closed"
"""
def annotation()
  "kakoi.pleme.io/closed"
end

@doc """
reason: Why a pod that states `word` may not start where `open` says what is not held, or nil. A word that is not known is refused, since the pod asked for something.

    reason("required", nil) #=> nil
    reason("required", "it shares the host's network") #=> "this pod asks to be closed (kakoi.pleme.io/closed), and it can not be here: it shares the host's network"
    reason("yes", nil) #=> "the annotation kakoi.pleme.io/closed takes the value required, not yes"
"""
def reason(word, open)
  if word.nil?
    nil
  elsif word != "required"
    "the annotation #{annotation} takes the value required, not #{word}"
  elsif open != nil
    "this pod asks to be closed (#{annotation}), and it can not be here: #{open}"
  end
end
