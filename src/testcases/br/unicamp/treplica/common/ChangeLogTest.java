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
import java.io.Serializable;
import java.util.ArrayList;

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
        ChangeLog log = 
            new ChangeLog(TreplicaTestUtil.testDirectory, new TestClient());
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
        ChangeLog log = 
            new ChangeLog(TreplicaTestUtil.testDirectory, new TestClient());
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
        ChangeLog log = 
            new ChangeLog(TreplicaTestUtil.testDirectory, new TestClient());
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
    
    public void testReadChangesNoCheckpoint() throws Exception {
        ObjectOutputStream stream = openOutpuStream("0-0.changes");
        stream.writeObject("change1");
        stream.writeObject("change2");
        stream.close();
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertNull(client.lastCheckpoint);
        assertEquals(2, client.changes.size());
        assertEquals("change1", client.changes.get(0));
        assertEquals("change2", client.changes.get(1));
    }
    
    public void testReadCheckpointNoChanges() throws Exception {
        ObjectOutputStream stream = openOutpuStream("1.checkpoint");
        stream.writeObject("change1|change2");
        stream.close();
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2", client.lastCheckpoint);
        assertEquals(0, client.changes.size());
    }
    
    public void testReadChangesAndCheckpoints1() throws Exception {
        ObjectOutputStream stream = openOutpuStream("0-0.changes");
        stream.writeObject("change1");
        stream.writeObject("change2");
        stream.close();
        stream = openOutpuStream("1.checkpoint");
        stream.writeObject("change1|change2");
        stream.close();
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2", client.lastCheckpoint);
        assertEquals(0, client.changes.size());
    }
    
    public void testReadChangesAndCheckpoints2() throws Exception {
        ObjectOutputStream stream = openOutpuStream("0-0.changes");
        stream.writeObject("change1");
        stream.writeObject("change2");
        stream.close();
        stream = openOutpuStream("1.checkpoint");
        stream.writeObject("change1|change2");
        stream.close();
        stream = openOutpuStream("1-0.changes");
        stream.writeObject("change3");
        stream.writeObject("change4");
        stream.close();
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2", client.lastCheckpoint);
        assertEquals(2, client.changes.size());
        assertEquals("change3", client.changes.get(0));
        assertEquals("change4", client.changes.get(1));
    }
    
    public void testReadChangesAndCheckpoints3() throws Exception {
        ObjectOutputStream stream = openOutpuStream("0-0.changes");
        stream.writeObject("change1");
        stream.writeObject("change2");
        stream.close();
        stream = openOutpuStream("1.checkpoint");
        stream.writeObject("change1|change2");
        stream.close();
        stream = openOutpuStream("1-0.changes");
        stream.writeObject("change3");
        stream.writeObject("change4");
        stream.close();
        stream = openOutpuStream("2.checkpoint");
        stream.writeObject("change1|change2|change3|change4");
        stream.close();
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2|change3|change4", client.lastCheckpoint);
        assertEquals(0, client.changes.size());
    }
    
    public void testReadManyChanges() throws Exception {
        ObjectOutputStream stream = openOutpuStream("1.checkpoint");
        stream.writeObject("change1|change2");
        stream.close();
        stream = openOutpuStream("1-0.changes");
        stream.writeObject("change3");
        stream.writeObject("change4");
        stream.close();
        stream = openOutpuStream("1-1.changes");
        stream.writeObject("change5");
        stream.writeObject("change6");
        stream.close();
        stream = openOutpuStream("1-2.changes");
        stream.writeObject("change7");
        stream.close();
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2", client.lastCheckpoint);
        assertEquals(5, client.changes.size());
        assertEquals("change3", client.changes.get(0));
        assertEquals("change4", client.changes.get(1));
        assertEquals("change5", client.changes.get(2));
        assertEquals("change6", client.changes.get(3));
        assertEquals("change7", client.changes.get(4));
    }
    
    public void testWriteReadChangesNoCheckpoint() throws Exception {
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, null);
        log.writeChange("change1");
        log.writeChange("change2");
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertNull(client.lastCheckpoint);
        assertEquals(2, client.changes.size());
        assertEquals("change1", client.changes.get(0));
        assertEquals("change2", client.changes.get(1));
    }
    
    public void testWriteReadCheckpointNoChanges() throws Exception {
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, null);
        log.writeCheckpoint("change1|change2");
        log.writeCheckpoint("change1|change2|change3|change4");
        
        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2|change3|change4", client.lastCheckpoint);
        assertEquals(0, client.changes.size());
    }
    
    public void testWriteReadChangesAndCheckpoints() throws Exception {
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, null);
        log.writeChange("change1");
        log.writeChange("change2");
        log.writeCheckpoint("change1|change2");
        log.writeChange("change3");
        log.writeChange("change4");

        TestClient client = new TestClient();
        new ChangeLog(TreplicaTestUtil.testDirectory, client);
        assertEquals("change1|change2", client.lastCheckpoint);
        assertEquals(2, client.changes.size());
        assertEquals("change3", client.changes.get(0));
        assertEquals("change4", client.changes.get(1));
    }
    
    public void testReadWriteChangesAndCheckpoints1() throws Exception {
        ObjectOutputStream outStream = openOutpuStream("0-0.changes");
        outStream.writeObject("change1");
        outStream.writeObject("change2");
        outStream.close();
        outStream = openOutpuStream("1.checkpoint");
        outStream.writeObject("change1|change2");
        outStream.close();
        
        TestClient client = new TestClient();
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, client);
        log.writeChange("change3");
        log.writeChange("change4");
        log.writeCheckpoint("change1|change2|change3|change4");
        log.writeChange("change5");
        log.writeChange("change6");

        ObjectInputStream inStream = openInputStream("1-0.changes");
        assertEquals("change3", inStream.readObject());
        assertEquals("change4", inStream.readObject());
        inStream = openInputStream("2.checkpoint");
        assertEquals("change1|change2|change3|change4", inStream.readObject());
        inStream = openInputStream("2-0.changes");
        assertEquals("change5", inStream.readObject());
        assertEquals("change6", inStream.readObject());
    }
    
    public void testReadWriteChangesAndCheckpoints2() throws Exception {
        ObjectOutputStream outStream = openOutpuStream("1.checkpoint");
        outStream.writeObject("start");
        outStream.close();
        outStream = openOutpuStream("1-0.changes");
        outStream.writeObject("change1");
        outStream.writeObject("change2");
        outStream.close();
        
        TestClient client = new TestClient();
        ChangeLog log = new ChangeLog(TreplicaTestUtil.testDirectory, client);
        log.writeChange("change3");
        log.writeChange("change4");

        ObjectInputStream inStream = openInputStream("1-1.changes");
        assertEquals("change3", inStream.readObject());
        assertEquals("change4", inStream.readObject());
        try {
            inStream.readObject();
            fail("Read extra object.");
        } catch (EOFException e) {}
    }
    
    private ObjectInputStream openInputStream(String name) throws IOException {
        String path = TreplicaTestUtil.testDirectory + File.separator + name;
        return new ObjectInputStream(new FileInputStream(path));
    }
    
    private ObjectOutputStream openOutpuStream(String name) throws IOException {
        String path = TreplicaTestUtil.testDirectory + File.separator + name;
        return new ObjectOutputStream(new FileOutputStream(path));
    }
    
    protected class TestClient implements ChangeLogClient {

        public ArrayList changes = new ArrayList();
        public Serializable lastCheckpoint;
        
        public void processChange(Serializable change) {
            changes.add(change);
        }

        public void processCheckpoint(Serializable checkpoint) {
            lastCheckpoint = checkpoint;
        }
    }
}
