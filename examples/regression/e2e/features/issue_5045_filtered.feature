@check_issue_5045_filtered
Feature: A removed row's reader after its list reran alone

	Scenario: Control: remove without the list rerunning first
		Given I see the app
		And I can access regression test 5045
		When I select the link filtered
		And I wait 2000ms
		Then I see row-1 has the text one
		And I see the page source contains id="row-1" 1 time
		When I click the button remove-1
		And I wait 100ms
		Then I see the page source contains id="row-1" 0 times
		And I see row-2 has the text two
		And I see stale-reads has the text 0

	Scenario: The list reran alone, then a root write removes a row
		Given I see the app
		And I can access regression test 5045
		When I select the link filtered
		And I wait 2000ms
		Then I see row-1 has the text one
		When I click the button rerun-list
		Then I see list-reruns has the text 1
		When I click the button remove-1
		And I wait 100ms
		Then I see the page source contains id="row-1" 0 times
		And I see row-2 has the text two
		And I see stale-reads has the text 0
