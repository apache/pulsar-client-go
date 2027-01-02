p = 'pulsar/producer_partition.go'
s = open(p).read()
pairs = [
    ("func (pi *pendingItem) matchesSendSequenceID(sequenceID uint64) bool {\n\treturn sequenceID == pi.sequenceID || sequenceID == pi.highestSequenceID\n}",
     "func (i *pendingItem) matchesSendSequenceID(sequenceID uint64) bool {\n\treturn sequenceID == i.sequenceID || sequenceID == i.highestSequenceID\n}"),
    ("func (pi *pendingItem) refusal() error {\n\tpi.Lock()\n\tdefer pi.Unlock()\n\treturn pi.refused\n}",
     "func (i *pendingItem) refusal() error {\n\ti.Lock()\n\tdefer i.Unlock()\n\treturn i.refused\n}"),
    ("func (pi *pendingItem) setRefusal(err error) {\n\tpi.Lock()\n\tdefer pi.Unlock()\n\tif pi.refused == nil {\n\t\tpi.refused = err\n\t}\n}",
     "func (i *pendingItem) setRefusal(err error) {\n\ti.Lock()\n\tdefer i.Unlock()\n\tif i.refused == nil {\n\t\ti.refused = err\n\t}\n}"),
]
for old, new in pairs:
    assert s.count(old) == 1, old
    s = s.replace(old, new)
open(p, 'w').write(s)
print('renamed')
