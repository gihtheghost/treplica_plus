/*
 * Replica - A Replicated Objects Testbed
 *
 * Copyright © 2006 Gustavo Maciel Dias Vieira
 *
 * This file is part of Replica.
 *
 * Replica is free software; you can redistribute it and/or modify it
 * under the terms of the GNU General Public License as published by the
 * Free Software Foundation; either version 2 of the License, or (at
 * your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the GNU
 * General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this program; if not, write to the
 * Free Software Foundation, Inc., 59 Temple Place - Suite 330,
 * Boston, MA 02111-1307, USA.
 */

package br.unicamp.replica;

import java.io.IOException;
import java.io.ObjectInput;
import java.io.ObjectOutput;

import org.jgroups.Header;

/**
 * This class implements a JavaGroups header, adding a local unique identifier
 * to a message. <p>
 *
 * @author Gustavo Maciel Dias Vieira
 */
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
