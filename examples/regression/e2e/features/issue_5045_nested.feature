@check_issue_5045_nested
Feature: A list nested in a row, over a shallower list

	Scenario: Removing the outer row does not run the inner list
		Given I see the app
		And I can access regression test 5045
		When I select the link nested
		And I wait 2000ms
		Then I see the page source contains id="group-1" 1 time
		When I click the button remove-group-1
		And I wait 100ms
		Then I see the page source contains id="group-1" 0 times
		And I see stale-reads has the text 0
