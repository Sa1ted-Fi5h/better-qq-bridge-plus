import fs from 'node:fs';
import path from 'node:path';

// 用法：node scripts/patch-snowluma-qzone-pics.mjs <SnowLuma安装目录>
// 例：node scripts/patch-snowluma-qzone-pics.mjs "D:/apps/SnowLuma"
const dir = process.argv[2];
if (!dir) {
  console.error('请传入 SnowLuma 安装目录，例如：node scripts/patch-snowluma-qzone-pics.mjs "D:/apps/SnowLuma"');
  process.exit(1);
}
const file = path.join(dir, 'index.mjs');
if (!fs.existsSync(file)) { console.error('index.mjs not found in: ' + dir); process.exit(1); }

let src = fs.readFileSync(file, 'utf8');
if (src.includes('rich_info') && src.includes('pictures: Array.isArray(value.rich_info)')) {
  console.log('already patched');
  process.exit(0);
}

const before = `	return {
		comment_id: id,
		uin: detailInteger(value.uin, \`\${field}.uin\`, 1),
		name: detailString(value.name, \`\${field}.name\`),
		time: detailInteger(value.create_time, \`\${field}.create_time\`),
		content: detailString(value.content, \`\${field}.content\`)
	};`;
const after = `	return {
		comment_id: id,
		uin: detailInteger(value.uin, \`\${field}.uin\`, 1),
		name: detailString(value.name, \`\${field}.name\`),
		time: detailInteger(value.create_time, \`\${field}.create_time\`),
		content: detailString(value.content, \`\${field}.content\`),
		pictures: Array.isArray(value.rich_info) ? value.rich_info.map((p) => p && typeof p.burl === "string" ? p.burl : "").filter(Boolean) : []
	};`;

if (!src.includes(before)) { console.error('mapQzoneComment body not found (version changed?)'); process.exit(2); }
src = src.replace(before, after);

// declare the new field in the action returnsSchema
const schemaBefore = `	comment_id: {
		type: "string",
		description: "评论 ID，在所属说说或父评论内唯一"
	}
};`;
const schemaAfter = `	comment_id: {
		type: "string",
		description: "评论 ID，在所属说说或父评论内唯一"
	},
	pictures: {
		type: "array",
		items: { type: "string" },
		description: "评论附图 URL（rich_info.burl）"
	}
};`;
if (src.includes(schemaBefore)) src = src.replace(schemaBefore, schemaAfter);
else console.log('[warn] returnsSchema block not found, skipped');

const backup = file + '.bak-qzone-pics-' + new Date().toISOString().replace(/[:.]/g, '-');
fs.copyFileSync(file, backup);
fs.writeFileSync(file, src);
console.log('patched SnowLuma index.mjs', fs.statSync(file).size, 'bytes; backup:', path.basename(backup));
