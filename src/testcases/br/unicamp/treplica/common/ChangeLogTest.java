/*
 * Treplica - I/O Optimized Replication Middleware
 *
 * Copyright © 2007 Gustavo Maciel Dias Vieira
 *
 * This file is part of Treplica.
 *
 * Treplica is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program.  If not, see <http://www.gnu.org/licenses/>.
 */

package br.unicamp.treplica.common;

import java.io.EOFException;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;

import junit.framework.TestCase;
import br.unicamp.treplica.TreplicaTestUtil;

public class ChangeLogTest extends TestCase {

    protected void setUp() {
        assertTrue(TreplicaTestUtil.removeTestDirectory());
        assertTrue(TreplicaTestUtil.createTestDirectory());
    }
    
    protected void tearDown() {
        assertTrue(TreplicaTestUtil.removeTestDirectory());
    }

    public void testWriteChangesNoCheckpoint() throws Exception {
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, null);
        log.writeChange("change1");
        log.writeChange("change2");
        
        ObjectInputStream stream = openInputStream("0-0.changes");
        assertEquals("change1", stream.readObject());
        assertEquals("change2", stream.readObject());
        try {
            stream.readObject();
            fail("Read extra object.");
        } catch (EOFException e) {}
    }
    
    public void testWriteCheckpointNoChanges() throws Exception {
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, null);
        log.writeCheckpoint("change1|change2");
        log.writeCheckpoint("change1|change2|change3|change4");
        
        ObjectInputStream stream = openInputStream("1.checkpoint");
        assertEquals("change1|change2", stream.readObject());
        try {
            stream.readObject();
            fail("Read extra object.");
        } catch (EOFException e) {}
        stream = openInputStream("2.checkpoint");
        assertEquals("change1|change2|change3|change4", stream.readObject());
        try {
            stream.readObject();
            fail("Read extra object.");
        } catch (EOFException e) {}
    }
    
    public void testWriteChangesAndCheckpoints() throws Exception {
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, null);
        log.writeChange("change1");
        log.writeChange("change2");
        log.writeCheckpoint("change1|change2");
        log.writeChange("change3");
        log.writeChange("change4");
        log.writeCheckpoint("change1|change2|change3|change4");
        
        ObjectInputStream stream = openInputStream("0-0.changes");
        assertEquals("change1", stream.readObject());
        assertEquals("change2", stream.readObject());
        stream = openInputStream("1.checkpoint");
        assertEquals("change1|change2", stream.readObject());
        stream = openInputStream("1-0.changes");
        assertEquals("change3", stream.readObject());
        assertEquals("change4", stream.readObject());
        stream = openInputStream("2.checkpoint");
        assertEquals("change1|change2|change3|change4", stream.readObject());
    }
    
    public void testReadChangesNoCheckpoint() throws IOException {
        ObjectOutputStream stream = openOutpuStream("0-1.changes");
    }
    
    private ObjectInputStream openInputStream(String name) throws IOException {
        String path = TreplicaTestUtil.testDirectory + File.separator + name;
        return new ObjectInputStream(new FileInputStream(path));
    }
    
    private ObjectOutputStream openOutpuStream(String name) throws IOException {
        String path = TreplicaTestUtil.testDirectory + File.separator + name;
        return new ObjectOutputStream(new FileOutputStream(path));
    }
}
