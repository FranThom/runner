// Package version holds the AnsibleForms version the Runner follows.
package version

// App is the AnsibleForms version the Runner follows, and the Runner's own version: Runner 7.9.0
// is the Runner of AnsibleForms 7.9.0, said in its hello and in its headers, and the tag of the
// image its jobs' pods copy it from. Follow app release moves it, and Release reads it from this
// line to name the release, so it stays one line of the form const App = "x.y.z" ; 0.0.0 until
// the first release followed, which releases nothing.
const App = "7.10.0"
