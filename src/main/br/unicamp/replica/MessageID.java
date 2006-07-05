/*
 * Copyright (C) 2006 Gustavo Maciel Dias Vieira
 * This file is distributed with the same license of prevayler.
 */

package prevaylerexperiments;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;

import org.jgroups.Header;

public class MessageID extends Header {

    private static final long serialVersionUID = 1404264263039307243L;

    private int _id;
    
    public MessageID() {
        super();
        _id = -1;
    }

    public MessageID(int id) {
        super();
        _id = id;
    }
    
    public int getId() {
        return _id;
    }

    public void writeExternal(ObjectOutput output) throws IOException {
        output.writeInt(_id);
    }

    public void readExternal(ObjectInput input) throws IOException,
            ClassNotFoundException {
        _id = input.readInt();
    }

    public long size() {
        return 4;
    }
}
