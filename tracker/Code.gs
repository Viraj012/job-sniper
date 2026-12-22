/**
 * Job Sniper → Google Sheet tracker (Google Apps Script web app).
 *
 * Setup (once):
 *   1. Create a Google Sheet. Extensions → Apps Script. Replace everything with this file. Save.
 *   2. Project Settings (gear) → Script properties → Add property:  KEY = <the key Claude gives you>
 *   3. Deploy → New deployment → type "Web app" → Execute as: Me · Who has access: Anyone → Deploy.
 *      Authorize when asked, then copy the Web app URL.
 *
 * The bot POSTs new jobs here; the ✅ Applied button in Discord calls ?a=applied; the weekly
 * report calls ?a=stats. Every request must carry the KEY, so nobody else can write to your sheet.
 */

const SHEET = 'Jobs';
const HEADERS = ['Found', 'Company', 'Role', 'Location', 'Pay', 'Match %', 'Missing skills', 'Experience',
                 'Section', 'Status', 'Applied on', 'Notes', 'Link', 'ID'];
const STATUSES = ['New', 'Applied', 'OA', 'Interview', 'Offer', 'Rejected', 'Skipped'];
const COL = Object.fromEntries(HEADERS.map((h, i) => [h, i + 1]));

function sheet_() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  let sh = ss.getSheetByName(SHEET);
  if (!sh) {
    sh = ss.insertSheet(SHEET, 0);
    sh.appendRow(HEADERS);
    sh.setFrozenRows(1);
    sh.getRange(1, 1, 1, HEADERS.length).setFontWeight('bold').setBackground('#1f2937').setFontColor('#ffffff');
    const rule = SpreadsheetApp.newDataValidation().requireValueInList(STATUSES, true).build();
    sh.getRange(2, COL['Status'], 5000, 1).setDataValidation(rule);
    sh.setColumnWidths(1, HEADERS.length, 120);
    sh.setColumnWidth(COL['Role'], 300);
    sh.hideColumns(COL['ID']);
  }
  return sh;
}

function authorized_(key) {
  const expected = PropertiesService.getScriptProperties().getProperty('KEY');
  return expected && key === expected;
}

function json_(obj) {
  return ContentService.createTextOutput(JSON.stringify(obj)).setMimeType(ContentService.MimeType.JSON);
}

function page_(title, body) {
  return HtmlService.createHtmlOutput(
    `<div style="font-family:-apple-system,system-ui,sans-serif;max-width:520px;margin:48px auto;padding:0 20px;text-align:center">
       <h2>${title}</h2><p style="color:#555">${body}</p>
       <p><a target="_top" href="${SpreadsheetApp.getActiveSpreadsheet().getUrl()}">Open my tracker →</a></p></div>`
  ).setTitle('Job Sniper').addMetaTag('viewport', 'width=device-width, initial-scale=1');
}

function esc_(s) {
  return String(s).replace(/[&<>"]/g, c => ({'&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;'}[c]));
}

// Bot → sheet: add newly alerted jobs (skips ones already logged).
function doPost(e) {
  const data = JSON.parse(e.postData.contents);
  if (!authorized_(data.key)) return json_({ok: false, error: 'bad key'});
  const lock = LockService.getScriptLock();
  lock.waitLock(20000);
  try {
    const sh = sheet_();
    const last = sh.getLastRow();
    const known = new Set(last > 1 ? sh.getRange(2, COL['ID'], last - 1, 1).getValues().map(r => r[0]) : []);
    const rows = (data.jobs || []).filter(j => !known.has(j.id)).map(j => [
      j.found, j.company, j.title, j.location, j.pay, j.match, j.missing, j.years,
      j.section, 'New', '', '', j.url, j.id]);
    if (rows.length) {
      sh.getRange(last + 1, 1, rows.length, HEADERS.length).setValues(rows);
      rows.forEach((r, i) => sh.getRange(last + 1 + i, COL['Role'])
        .setFormula(`=HYPERLINK("${r[COL['Link'] - 1].replace(/"/g, '""')}","${String(r[COL['Role'] - 1]).replace(/"/g, '""')}")`));
    }
    return json_({ok: true, added: rows.length});
  } finally {
    lock.releaseLock();
  }
}

function doGet(e) {
  const p = e.parameter || {};
  if (!authorized_(p.k)) return page_('🔒 Not allowed', 'This link is missing the right key.');

  if (p.a === 'applied') {
    const sh = sheet_();
    const last = sh.getLastRow();
    const ids = last > 1 ? sh.getRange(2, COL['ID'], last - 1, 1).getValues().map(r => r[0]) : [];
    const i = ids.indexOf(p.id);
    if (i < 0) return page_('🤔 Job not found', 'It may not have been logged yet. Try again in a minute.');
    const row = i + 2;
    const company = sh.getRange(row, COL['Company']).getValue();
    const role = sh.getRange(row, COL['Role']).getDisplayValue();
    if (sh.getRange(row, COL['Status']).getValue() !== 'Applied') {
      sh.getRange(row, COL['Status']).setValue('Applied');
      sh.getRange(row, COL['Applied on']).setValue(Utilities.formatDate(new Date(), 'America/New_York', 'yyyy-MM-dd'));
    }
    return page_('✅ Marked as applied', `${esc_(company)}: ${esc_(role)}<br>Good luck!`);
  }

  if (p.a === 'stats') {
    const sh = sheet_();
    const last = sh.getLastRow();
    const rows = last > 1 ? sh.getRange(2, 1, last - 1, HEADERS.length).getValues() : [];
    const weekAgo = new Date(Date.now() - 7 * 24 * 3600 * 1000);
    const by = {};
    let appliedWeek = 0, appliedTotal = 0;
    rows.forEach(r => {
      const st = r[COL['Status'] - 1] || 'New';
      by[st] = (by[st] || 0) + 1;
      const on = r[COL['Applied on'] - 1];
      if (on) {
        appliedTotal++;
        if (new Date(on) >= weekAgo) appliedWeek++;
      }
    });
    return json_({by_status: by, applied_week: appliedWeek, applied_total: appliedTotal, logged: rows.length});
  }

  return page_('Job Sniper tracker', 'Running.');
}
