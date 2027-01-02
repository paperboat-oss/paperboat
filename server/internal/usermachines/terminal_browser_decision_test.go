package usermachines

import "testing"

// While a browser is let in, the decision is made again around the machine's answer: an invitation in between, which moves only the
// team's number, refuses nobody, and a changed role, member or policy does.
func TestABrowserTerminalDecisionStaysWithAnInvitation(t *testing.T) {
	was := TerminalBrowserDecision{AccountID: "a", SessionID: "s", Role: TerminalBrowserRoleViewer, TeamID: "t", TeamGeneration: 1, MembershipGeneration: 1, BindingGeneration: 1, PolicyGeneration: 1}
	now := was
	now.TeamGeneration++
	if !sameTerminalBrowserDecision(was, now) {
		t.Error("an invitation refused a browser that is being let in")
	}
	for name, change := range map[string]func(*TerminalBrowserDecision){
		"role":    func(d *TerminalBrowserDecision) { d.Role = TerminalBrowserRoleInteractive },
		"member":  func(d *TerminalBrowserDecision) { d.MembershipGeneration++ },
		"binding": func(d *TerminalBrowserDecision) { d.BindingGeneration++ },
		"policy":  func(d *TerminalBrowserDecision) { d.PolicyGeneration++ },
		"team":    func(d *TerminalBrowserDecision) { d.TeamID = "other" },
	} {
		now := was
		change(&now)
		if sameTerminalBrowserDecision(was, now) {
			t.Errorf("another %s is the same decision", name)
		}
	}
}
