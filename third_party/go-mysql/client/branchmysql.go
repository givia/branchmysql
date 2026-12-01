package client

import (
	"github.com/go-mysql-org/go-mysql/mysql"
)

// SetMultiStatements (BranchMySQL patch) switches multi-statement execution
// on or off for this connection with COM_SET_OPTION, as
// mysql_set_server_option() does.
func (c *Conn) SetMultiStatements(on bool) error {
	opt := byte(1) // MYSQL_OPTION_MULTI_STATEMENTS_OFF
	if on {
		opt = 0
	}
	if err := c.writeCommandBuf(mysql.COM_SET_OPTION, []byte{opt, 0}); err != nil {
		return err
	}
	data, err := c.ReadPacket()
	if err != nil {
		return err
	}
	if data[0] == mysql.ERR_HEADER {
		return c.handleErrorPacket(data)
	}
	return nil
}

// ResetConnection (BranchMySQL patch) sends COM_RESET_CONNECTION: the server
// rolls back, drops temporary tables and resets session variables.
func (c *Conn) ResetConnection() error {
	if err := c.writeCommand(mysql.COM_RESET_CONNECTION); err != nil {
		return err
	}
	_, err := c.readOK()
	return err
}
