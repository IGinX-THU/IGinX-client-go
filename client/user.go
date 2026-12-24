package client

import "github.com/THUIGinX/IGinX-client-go/rpc"

type User struct {
	Username string
	Type     rpc.UserType
	Auths    []rpc.AuthType
}

func newUsers(usernames []string, types []rpc.UserType, auths [][]rpc.AuthType) []User {
	var users []User
	for i, username := range usernames {
		users = append(users, User{Username: username, Type: types[i], Auths: auths[i]})
	}
	return users
}
