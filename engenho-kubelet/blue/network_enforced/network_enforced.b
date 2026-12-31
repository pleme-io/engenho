@moduledoc """
network_enforced answers a pod that asks for its network to be enforced: why it may not start here, or nil.

A pod that asks for nothing runs, and a node that holds no network policy says so in an event. One that carries the annotation is refused where nothing enforces it, whatever the node enforces otherwise. So is every pod of a namespace that is airgapped.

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

@doc """
airgap: The annotation by which a namespace is airgapped. Its values are `closed` and `off`.

    airgap #=> "engenho.io/airgap"
"""
def airgap()
  "engenho.io/airgap"
end

@doc """
unclosed: Why a pod of a namespace that states `word` may not start where `open` says what is not held, or nil. A word that is not known is refused, since the namespace asked for something.

    unclosed(nil, "why") #=> nil
    unclosed("off", "why") #=> nil
    unclosed("closed", nil) #=> nil
    unclosed("closed", "it shares the host's network") #=> "its namespace is airgapped (engenho.io/airgap), and nothing here keeps it closed: it shares the host's network"
    unclosed("yes", nil) #=> "the annotation engenho.io/airgap takes the values closed and off, not yes"
"""
def unclosed(word, open)
  if word.nil? or word == "off"
    nil
  elsif word != "closed"
    "the annotation #{airgap} takes the values closed and off, not #{word}"
  elsif open != nil
    "its namespace is airgapped (#{airgap}), and nothing here keeps it closed: #{open}"
  end
end

@doc """
unheld: Why a pod may not start for what it or its namespace asks of its network, or nil. `facts` has the two words, `network` and `airgap`.

    unheld({}, "why") #=> nil
    unheld({"network" => "enforce"}, nil) #=> nil
    unheld({"airgap" => "yes"}, nil) #=> "the annotation engenho.io/airgap takes the values closed and off, not yes"
"""
def unheld(facts, open)
  asked = reason(facts["network"], open)
  if asked.nil?
    unclosed(facts["airgap"], open)
  else
    asked
  end
end
