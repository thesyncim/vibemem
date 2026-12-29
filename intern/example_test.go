package intern_test

import (
	"fmt"

	"github.com/thesyncim/vibemem/intern"
)

func Example() {
	var keys intern.KeyInterner
	id0 := keys.InternString("user")
	id1 := keys.Intern([]byte("role"))
	id2 := keys.InternString("user")
	fmt.Println(id0, id1, id2, string(keys.Key(id1)))
	// Output:
	// 0 1 0 role
}
